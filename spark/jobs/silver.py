"""Zone SILVER : transactions décodées, nettoyées, enrichies du profil client, carte pseudonymisée.

Lit la table bronze/transactions (en flux), puis pour chaque micro-lot :
  1. décode le JSON et écarte les lignes invalides ; supprime les doublons ;
  2. joint le profil client COURANT (reconstruit depuis les événements Debezium de bronze/clients) ;
  3. remplace le n° de carte par un hash SHA-256 salé (card_hash) + une version masquée (card_masked) ;
  4. écrit dans silver/transactions_enriched avec un MERGE sur transaction_id (pas de doublon, même si un lot est rejoué).

Le n° de carte en clair n'existe PAS dans la table silver.

Lancement :
  spark-submit /opt/jobs/silver.py --once    # traite ce qui est déjà dans bronze puis s'arrête
  spark-submit /opt/jobs/silver.py           # en continu
Variable d'environnement obligatoire : CARD_HASH_SECRET (le sel du hash).
"""
import os
import sys

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, LongType,
                               StringType, StructField, StructType)

BUCKET = "s3a://datalake"
BRONZE_TX = f"{BUCKET}/bronze/transactions"
BRONZE_CLIENTS = f"{BUCKET}/bronze/clients"
SILVER_TX = f"{BUCKET}/silver/transactions_enriched"
CHECKPOINT = f"{BUCKET}/_checkpoints/silver_transactions"

TX_SCHEMA = StructType([
    StructField("transaction_id", StringType()),
    StructField("card_number", StringType()),
    StructField("amount", LongType()),
    StructField("currency", StringType()),
    StructField("merchant", StringType()),
    StructField("country", StringType()),
    StructField("timestamp", StringType()),
    StructField("is_fraud", BooleanType()),
    StructField("fraud_type", StringType()),
])

CLIENT_SCHEMA = StructType([
    StructField("client_id", IntegerType()),
    StructField("card_number", StringType()),
    StructField("credit_limit", DoubleType()),
    StructField("home_country", StringType()),
    StructField("home_city", StringType()),
])

# Enveloppe Debezium : on ne garde que ce qui sert (before, after, op, ts_ms)
ENVELOPE_SCHEMA = StructType([
    StructField("before", CLIENT_SCHEMA),
    StructField("after", CLIENT_SCHEMA),
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),
])


def current_clients_from(raw):
    """Profil COURANT de chaque client, à partir des événements Debezium bruts (bronze/clients)."""
    ev = (
        raw.select(F.from_json("raw_value", ENVELOPE_SCHEMA).alias("e"), "kafka_offset")
        .where(F.col("e").isNotNull())            # ignore les messages vides (tombstones) ou illisibles
        .select(
            F.coalesce(F.col("e.after.client_id"), F.col("e.before.client_id")).alias("client_id"),
            F.col("e.op").alias("op"),
            F.col("e.ts_ms").alias("ts_ms"),
            "kafka_offset",
            F.col("e.after").alias("after"),
        )
        .where(F.col("client_id").isNotNull())
    )
    w = Window.partitionBy("client_id").orderBy(F.col("ts_ms").desc(), F.col("kafka_offset").desc())
    latest = ev.withColumn("rn", F.row_number().over(w)).where("rn = 1")
    return (
        latest.where(F.col("op") != "d")          # un client supprimé n'a plus de profil
        .select("after.client_id", "after.card_number", "after.credit_limit",
                "after.home_country", "after.home_city")
    )


def clean_transactions(raw):
    """Décode le JSON, écarte les lignes invalides, supprime les doublons."""
    t = raw.select(F.from_json("raw_value", TX_SCHEMA).alias("t")).select("t.*")
    valid = t.where(
        F.col("transaction_id").isNotNull()
        & F.col("card_number").isNotNull()
        & (F.col("amount") > 0)
        & F.col("timestamp").isNotNull()
    )
    return (
        valid.dropDuplicates(["transaction_id"])
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .drop("timestamp")
        .where(F.col("event_time").isNotNull())
    )


def enrich(tx, clients, secret):
    """Jointure avec le profil client + pseudonymisation de la carte."""
    joined = tx.join(F.broadcast(clients), on="card_number", how="left")   # left : on garde les cartes inconnues
    return joined.select(
        "transaction_id",
        F.sha2(F.concat(F.lit(secret), F.lit(":"), F.col("card_number")), 256).alias("card_hash"),
        F.concat(F.substring("card_number", 1, 6), F.lit("******"),
                 F.substring("card_number", -4, 4)).alias("card_masked"),
        "amount", "currency", "merchant", "country", "event_time",
        "client_id", "credit_limit", "home_country", "home_city",
        F.col("client_id").isNotNull().alias("profile_found"),
        "is_fraud", "fraud_type",
        F.current_timestamp().alias("silver_processed_at"),
    )


def table_exists(spark, path):
    try:
        spark.read.format("delta").load(path)
        return True
    except Exception:
        return False


def make_batch_processor(secret):
    def process_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        spark = batch_df.sparkSession
        clients = current_clients_from(spark.read.format("delta").load(BRONZE_CLIENTS))
        silver = enrich(clean_transactions(batch_df), clients, secret).cache()
        n = silver.count()
        if not table_exists(spark, SILVER_TX):
            silver.write.format("delta").mode("append").save(SILVER_TX)
        else:
            silver.createOrReplaceTempView("silver_batch")
            spark.sql(f"MERGE INTO delta.`{SILVER_TX}` t USING silver_batch s "
                      "ON t.transaction_id = s.transaction_id "
                      "WHEN NOT MATCHED THEN INSERT *")
        silver.unpersist()
        print(f"[silver] lot {batch_id} : {n} transactions traitées")
    return process_batch


def main():
    secret = os.environ.get("CARD_HASH_SECRET")
    if not secret:
        sys.exit("CARD_HASH_SECRET est absent : définis-le dans le fichier .env puis relance le conteneur spark.")
    once = "--once" in sys.argv

    spark = SparkSession.builder.appName("silver-transactions").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    writer = (
        spark.readStream.format("delta").load(BRONZE_TX)
        .writeStream.foreachBatch(make_batch_processor(secret))
        .option("checkpointLocation", CHECKPOINT)
        .queryName("silver_transactions")
    )
    writer = writer.trigger(availableNow=True) if once else writer.trigger(processingTime="5 seconds")
    query = writer.start()
    print(f"Silver démarré ({'une passe' if once else 'en continu'})")
    query.awaitTermination()
    if once:
        print("Terminé : tout ce qui était dans bronze est dans silver.")


if __name__ == "__main__":
    main()
