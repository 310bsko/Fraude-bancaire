"""Zone GOLD : score de risque par règles + alertes.

Lit silver/transactions_enriched (en flux). Pour chaque micro-lot :
  1. recharge depuis silver l'HISTORIQUE récent des cartes concernées (les règles "rafale" et
     "voyage impossible" ont besoin de savoir ce qui s'est passé juste avant) ;
  2. applique les 4 règles du cahier des charges et additionne les points ;
  3. écrit gold/scores (toutes les transactions notées) et gold/alerts (seulement les suspectes),
     avec un MERGE sur transaction_id (pas de doublon si un lot est rejoué).

Les étiquettes (is_fraud, fraud_type) ne sont JAMAIS lues par les règles : elles sont recopiées
dans gold/scores uniquement pour mesurer la qualité de la détection (evaluate_gold.py).
gold/alerts, destiné aux analystes, ne contient pas ces étiquettes.

Lancement :
  spark-submit /opt/jobs/gold.py --once            # traite ce qui est déjà dans silver puis s'arrête
  spark-submit /opt/jobs/gold.py                   # en continu
  spark-submit /opt/jobs/gold.py --once --reset    # efface gold puis recalcule tout (après avoir changé les règles)
"""
import sys

from pyspark.sql import SparkSession, Window, functions as F

# ---------------------- Paramètres des règles (à ajuster en testant) ----------------------
POINTS = {
    "montant_eleve": 40,       # montant > plafond du client
    "pays_inhabituel": 30,     # pays différent du pays habituel
    "rafale": 50,              # plus de BURST_MAX transactions en BURST_WINDOW_SEC secondes
    "voyage_impossible": 60,   # pays différent de la transaction précédente, en moins de TRAVEL_WINDOW_MIN minutes
}
THRESHOLD = 40                 # score >= seuil  =>  transaction suspecte (le cahier propose 70 : voir evaluate_gold.py)
BURST_WINDOW_SEC = 60
BURST_MAX = 5
TRAVEL_WINDOW_MIN = 30
# -------------------------------------------------------------------------------------------

BUCKET = "s3a://datalake"
SILVER_TX = f"{BUCKET}/silver/transactions_enriched"
GOLD_SCORES = f"{BUCKET}/gold/scores"
GOLD_ALERTS = f"{BUCKET}/gold/alerts"
CHECKPOINT = f"{BUCKET}/_checkpoints/gold_scores"


def score(df):
    """Applique les règles sur un DataFrame silver (historique + lot). Pure, sans E/S : facile à tester."""
    t = F.col("event_time").cast("double")
    df = df.withColumn("t_sec", t)

    w_burst = Window.partitionBy("card_hash").orderBy("t_sec").rangeBetween(-BURST_WINDOW_SEC, 0)
    w_prev = Window.partitionBy("card_hash").orderBy("t_sec", "transaction_id")

    df = (
        df.withColumn("tx_count_window", F.count(F.lit(1)).over(w_burst))
        .withColumn("prev_country", F.lag("country").over(w_prev))
        .withColumn("gap_sec", F.col("t_sec") - F.lag("t_sec").over(w_prev))
    )

    r_amount = F.coalesce(F.col("amount") > F.col("credit_limit"), F.lit(False))
    r_country = F.coalesce(F.col("country") != F.col("home_country"), F.lit(False))
    r_burst = F.col("tx_count_window") > BURST_MAX
    # Voyage impossible : pays différent de la transaction précédente, en moins de 30 min,
    # ET paiement actuel hors du pays habituel (le simple retour au pays d'origine n'est pas une alerte).
    r_travel = F.coalesce(
        (F.col("country") != F.col("prev_country")) & (F.col("gap_sec") < TRAVEL_WINDOW_MIN * 60)
        & (F.col("country") != F.col("home_country")), F.lit(False))

    rules = {"montant_eleve": r_amount, "pays_inhabituel": r_country,
             "rafale": r_burst, "voyage_impossible": r_travel}
    total = sum(F.when(cond, POINTS[name]).otherwise(0) for name, cond in rules.items())
    reasons = F.concat_ws(",", *[F.when(cond, F.lit(name)) for name, cond in rules.items()])

    return (
        df.withColumn("score", total.cast("int"))
        .withColumn("reasons", reasons)
        .withColumn("is_suspect", F.col("score") >= THRESHOLD)
        .withColumn("scored_at", F.current_timestamp())
        .drop("t_sec")
    )


def table_exists(spark, path):
    try:
        spark.read.format("delta").load(path)
        return True
    except Exception:
        return False


def upsert(spark, df, path, view):
    """Ajoute les lignes absentes (clé transaction_id) : idempotent."""
    if not table_exists(spark, path):
        df.write.format("delta").mode("append").save(path)
        return
    df.createOrReplaceTempView(view)
    spark.sql(f"MERGE INTO delta.`{path}` t USING {view} s "
              "ON t.transaction_id = s.transaction_id WHEN NOT MATCHED THEN INSERT *")


def score_batch(batch_df, silver_df):
    """Note les transactions du lot en s'appuyant sur l'historique récent de leurs cartes dans silver."""
    cards = batch_df.select("card_hash").distinct()
    t_min = batch_df.agg(F.min("event_time")).first()[0]
    history = (
        silver_df
        .join(F.broadcast(cards), "card_hash", "left_semi")
        .where(F.col("event_time") >= F.lit(t_min) - F.expr(f"INTERVAL {TRAVEL_WINDOW_MIN} MINUTES"))
    )
    return (
        score(history)
        .join(batch_df.select("transaction_id"), "transaction_id", "left_semi")   # on ne garde que le lot
        .select("transaction_id", "card_hash", "card_masked", "amount", "currency", "merchant", "country",
                "event_time", "client_id", "credit_limit", "home_country", "profile_found",
                "tx_count_window", "prev_country", "gap_sec", "score", "reasons", "is_suspect", "scored_at",
                "is_fraud", "fraud_type")
    )


def process_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    spark = batch_df.sparkSession
    scored = score_batch(batch_df, spark.read.format("delta").load(SILVER_TX)).cache()
    n, suspects = scored.count(), scored.where("is_suspect").count()
    upsert(spark, scored, GOLD_SCORES, "gold_batch_scores")
    alerts = scored.where("is_suspect").drop("is_fraud", "fraud_type", "is_suspect")
    upsert(spark, alerts, GOLD_ALERTS, "gold_batch_alerts")
    scored.unpersist()
    print(f"[gold] lot {batch_id} : {n} transactions notées, {suspects} alertes")


def reset(spark):
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    for p in (GOLD_SCORES, GOLD_ALERTS, CHECKPOINT):
        path = jvm.org.apache.hadoop.fs.Path(p)
        fs = path.getFileSystem(conf)
        if fs.exists(path):
            fs.delete(path, True)
            print(f"supprimé : {p}")


def main():
    once = "--once" in sys.argv
    spark = SparkSession.builder.appName("gold-scoring").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if "--reset" in sys.argv:
        reset(spark)

    writer = (
        spark.readStream.format("delta").option("skipChangeCommits", "true").load(SILVER_TX)
        .writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT)
        .queryName("gold_scoring")
    )
    writer = writer.trigger(availableNow=True) if once else writer.trigger(processingTime="5 seconds")
    query = writer.start()
    print(f"Gold démarré ({'une passe' if once else 'en continu'}), seuil = {THRESHOLD}")
    query.awaitTermination()
    if once:
        print("Terminé : tout ce qui était dans silver est noté.")


if __name__ == "__main__":
    main()
