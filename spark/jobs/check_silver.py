"""Vérifie la zone silver : volumes, doublons, jointure, pseudonymisation, étiquettes."""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("check-silver").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

silver = spark.read.format("delta").load("s3a://datalake/silver/transactions_enriched")
bronze_n = spark.read.format("delta").load("s3a://datalake/bronze/transactions").count()

n = silver.count()
print(f"\n=== silver/transactions_enriched : {n} lignes (bronze : {bronze_n}) ===")
print("Doublons de transaction_id :", n - silver.select("transaction_id").distinct().count())
print("Colonnes :", ", ".join(silver.columns))

print("\n--- Confidentialité ---")
print("Colonne 'card_number' présente :", "card_number" in silver.columns)
leaks = 0
for c, t in silver.dtypes:
    if t == "string":
        leaks += silver.where(F.col(c).rlike("^[0-9]{16}$")).count()
print("Valeurs qui ressemblent à un n° de carte en clair (16 chiffres) :", leaks)

print("\n--- Jointure avec le profil client ---")
silver.groupBy("profile_found").count().show()

print("--- Étiquettes (servent à évaluer, pas à noter) ---")
silver.groupBy("fraud_type").count().orderBy("count", ascending=False).show()

print("--- Aperçu ---")
silver.select("transaction_id", "card_hash", "card_masked", "amount", "country",
              "event_time", "credit_limit", "home_country", "is_fraud").show(5, truncate=18)
