"""Zone BRONZE : copie brute de Kafka vers Delta Lake (MinIO), sans aucune transformation.

Deux flux dans le même job :
  topic transactions        -> s3a://datalake/bronze/transactions
  topic bank.public.clients -> s3a://datalake/bronze/clients

On garde le message tel quel (raw_value = JSON en texte) + les métadonnées Kafka.
Le JSON sera décodé à l'étape suivante (silver).

Lancement :
  spark-submit /opt/jobs/bronze.py           # en continu (Ctrl+C pour arrêter)
  spark-submit /opt/jobs/bronze.py --once    # traite ce qui est déjà dans Kafka puis s'arrête
"""
import sys

from pyspark.sql import SparkSession, functions as F

BUCKET = "s3a://datalake"
KAFKA = "kafka:19092"          # adresse INTERNE de Kafka (entre conteneurs)
STREAMS = [
    ("transactions", "transactions"),
    ("clients", "bank.public.clients"),
]


def start_stream(spark, name, topic, once):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    bronze = raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_value"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_at"),
    )
    writer = (
        bronze.writeStream.format("delta")
        .outputMode("append")
        .queryName(f"bronze_{name}")
        .option("checkpointLocation", f"{BUCKET}/_checkpoints/bronze_{name}")
    )
    if once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="5 seconds")
    return writer.start(f"{BUCKET}/bronze/{name}")


def main():
    once = "--once" in sys.argv
    spark = SparkSession.builder.appName("bronze-ingest").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    queries = [start_stream(spark, name, topic, once) for name, topic in STREAMS]
    print(f"Bronze démarré ({'une passe' if once else 'en continu'}) : "
          + ", ".join(q.name for q in queries))

    if once:
        for q in queries:
            q.awaitTermination()
        print("Terminé : tout ce qui était dans Kafka est dans la zone bronze.")
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
