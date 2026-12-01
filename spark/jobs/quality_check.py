"""Contrôle qualité des zones silver et gold.

Code de sortie 1 si une vérification échoue : Airflow marque alors la tâche en échec.
Lancement : spark-submit /opt/jobs/quality_check.py
"""
import sys

from pyspark.sql import SparkSession, functions as F

BRONZE = "s3a://datalake/bronze/transactions"
SILVER = "s3a://datalake/silver/transactions_enriched"
SCORES = "s3a://datalake/gold/scores"
ALERTS = "s3a://datalake/gold/alerts"
KEYS = ["transaction_id", "card_hash", "amount", "event_time"]


def clear_card_values(df):
    """Nombre de valeurs textuelles qui sont exactement un numéro de 16 chiffres."""
    n = 0
    for col, dtype in df.dtypes:
        if dtype == "string":
            n += df.where(F.col(col).rlike("^[0-9]{16}$")).count()
    return n


def run_checks(silver, scores, alerts, bronze_n=None):
    """Retourne une liste de (nom, ok, détail). Fonction pure : testable sans MinIO."""
    checks = []

    def add(name, ok, detail):
        checks.append((name, bool(ok), detail))

    ns, ng, na = silver.count(), scores.count(), alerts.count()
    add("silver n'est pas vide", ns > 0, f"{ns} lignes")
    add("silver et gold/scores ont le même nombre de lignes", ns == ng, f"silver={ns}, gold/scores={ng}")
    add("aucun doublon de transaction_id dans silver",
        ns == silver.select("transaction_id").distinct().count(), f"{ns} lignes")
    add("aucun doublon de transaction_id dans gold/scores",
        ng == scores.select("transaction_id").distinct().count(), f"{ng} lignes")

    suspects = scores.where("is_suspect").count()
    add("gold/alerts = transactions suspectes de gold/scores", na == suspects, f"alertes={na}, suspectes={suspects}")
    leaked_labels = {"is_fraud", "fraud_type"} & set(alerts.columns)
    add("gold/alerts ne contient pas les étiquettes de fraude", not leaked_labels, str(sorted(leaked_labels) or "ok"))

    has_card_col = any("card_number" in df.columns for df in (silver, scores, alerts))
    add("aucune colonne card_number (silver, gold)", not has_card_col, "ok" if not has_card_col else "colonne présente")
    clear = sum(clear_card_values(df) for df in (silver, scores, alerts))
    add("aucun numéro de carte de 16 chiffres en clair (silver, gold)", clear == 0, f"{clear} valeur(s)")

    null_silver = silver.where(" OR ".join(f"{k} IS NULL" for k in KEYS)).count()
    null_gold = scores.where(" OR ".join(f"{k} IS NULL" for k in KEYS + ["score"])).count()
    add("aucune valeur manquante sur les colonnes clés", null_silver + null_gold == 0,
        f"silver={null_silver}, gold={null_gold}")

    found = silver.where("profile_found").count()
    add("profil client trouvé pour au moins 99 % des transactions", ns > 0 and found / ns >= 0.99,
        f"{found}/{ns}")

    if bronze_n is not None:
        checks.append((f"info : bronze contient {bronze_n} messages, silver {ns} transactions valides", True, ""))
    return checks


def main():
    spark = SparkSession.builder.appName("quality-check").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    read = lambda p: spark.read.format("delta").load(p)
    checks = run_checks(read(SILVER), read(SCORES), read(ALERTS), bronze_n=read(BRONZE).count())

    print("\n=== Contrôle qualité ===")
    for name, ok, detail in checks:
        print(f"[{'OK' if ok else 'ECHEC'}] {name}" + (f" ({detail})" if detail else ""))
    failed = [c for c in checks if not c[1]]
    print(f"\n{len(checks) - len(failed)}/{len(checks)} vérifications réussies")
    spark.stop()
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
