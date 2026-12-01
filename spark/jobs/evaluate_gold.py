"""Mesure la qualité de la détection en comparant les scores (gold/scores) aux étiquettes du simulateur.

  spark-submit /opt/jobs/evaluate_gold.py                              # toutes les transactions
  spark-submit /opt/jobs/evaluate_gold.py --since 2026-11-30T23:30:00  # seulement depuis cette heure (UTC)
  spark-submit /opt/jobs/evaluate_gold.py --threshold 50               # détail par type pour un autre seuil

Deux façons de compter :
  - par transaction : chaque transaction frauduleuse est-elle signalée ?
  - par cas         : chaque fraude (une carte + un type de fraude) est-elle signalée au moins une fois ?
    C'est ce qui compte pour l'analyste : dès la 1re alerte sur la carte, il la bloque.
    (La règle "rafale" ne se déclenche qu'à la 6e transaction : les 5 premières ne peuvent pas être signalées.)
"""
import sys

from pyspark.sql import SparkSession, functions as F

THRESHOLDS = (30, 40, 50, 60, 70)


def arg(name, default=None):
    return sys.argv[sys.argv.index(name) + 1] if name in sys.argv else default


def evaluate(df, threshold, thresholds=THRESHOLDS):
    key = F.concat_ws("|", "card_hash", "fraud_type")
    fraud = F.col("is_fraud")

    aggs = [F.count(F.lit(1)).alias("n"),
            F.sum(F.when(fraud, 1).otherwise(0)).alias("frauds"),
            F.countDistinct(F.when(fraud, key)).alias("cases")]
    for th in thresholds:
        hit = F.col("score") >= th
        aggs += [F.sum(F.when(hit, 1).otherwise(0)).alias(f"alerts_{th}"),
                 F.sum(F.when(hit & fraud, 1).otherwise(0)).alias(f"tp_{th}"),
                 F.countDistinct(F.when(hit & fraud, key)).alias(f"cases_{th}")]
    r = df.agg(*aggs).first()

    print(f"\nTransactions évaluées : {r['n']}  dont frauduleuses : {r['frauds']} "
          f"({100 * r['frauds'] / max(r['n'], 1):.1f} %), soit {r['cases']} cas de fraude")
    print("\nseuil | alertes | vraies | fausses | rappel (transactions) | précision | cas trouvés")
    for th in thresholds:
        a, tp, c = r[f"alerts_{th}"], r[f"tp_{th}"], r[f"cases_{th}"]
        mark = "  <-- seuil de gold" if th == threshold else ""
        print(f"{th:>5} | {a:>7} | {tp:>6} | {a - tp:>7} | {100 * tp / max(r['frauds'], 1):>20.0f} % | "
              f"{100 * tp / max(a, 1):>8.0f} % | {c}/{r['cases']} ({100 * c / max(r['cases'], 1):.0f} %){mark}")

    hit = F.col("score") >= threshold
    print(f"\nDétail par type de fraude, seuil {threshold} :")
    print("type                | transactions détectées | cas trouvés")
    for t in (df.where(fraud).groupBy("fraud_type")
                .agg(F.count(F.lit(1)).alias("n"), F.sum(F.when(hit, 1).otherwise(0)).alias("d"),
                     F.countDistinct(key).alias("cases"),
                     F.countDistinct(F.when(hit, key)).alias("cases_found"))
                .orderBy("fraud_type").collect()):
        print(f"{t['fraud_type']:<19} | {t['d']:>10}/{t['n']:<11} | {t['cases_found']}/{t['cases']}")

    fp = (df.where(hit & ~fraud).groupBy("reasons").count().orderBy(F.desc("count")).collect())
    print(f"\nOrigine des fausses alertes au seuil {threshold} (règles déclenchées) :")
    for x in fp:
        print(f"  {x['reasons']:<45} {x['count']}")
    if not fp:
        print("  aucune")


def main():
    spark = SparkSession.builder.appName("evaluate-gold").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    threshold = int(arg("--threshold", 40))
    since = arg("--since")

    df = spark.read.format("delta").load("s3a://datalake/gold/scores")
    if since:
        df = df.where(F.col("event_time") >= F.lit(since).cast("timestamp"))
        print(f"Période : transactions depuis {since} (UTC)")
    evaluate(df, threshold)

    print("\n--- Exemples d'alertes (ce que verra l'analyste : sans étiquette de fraude) ---")
    alerts = spark.read.format("delta").load("s3a://datalake/gold/alerts")
    if since:
        alerts = alerts.where(F.col("event_time") >= F.lit(since).cast("timestamp"))
    (alerts.orderBy(F.desc("score"), F.desc("event_time"))
           .select("event_time", "card_masked", "amount", "country", "score", "reasons")
           .show(8, truncate=30))


if __name__ == "__main__":
    main()
