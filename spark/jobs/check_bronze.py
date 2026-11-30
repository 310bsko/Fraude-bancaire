"""Vérifie le contenu de la zone bronze (nombre de lignes + aperçu)."""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("check-bronze").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

for name in ("transactions", "clients"):
    df = spark.read.format("delta").load(f"s3a://datalake/bronze/{name}")
    print(f"\n=== bronze/{name} : {df.count()} lignes ===")
    (df.select("kafka_partition", "kafka_offset", "kafka_timestamp",
               F.substring("raw_value", 1, 90).alias("raw_value (début)"))
       .show(3, truncate=False))
