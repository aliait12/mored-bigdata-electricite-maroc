"""Kafka -> Delta Bronze pour MORED v2.0 : ligne brute conservee, un topic par fichier source."""
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

run_id = sys.argv[1]
spark = SparkSession.builder.appName("bronze-v2").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribePattern", rf"mored\.v2\.{run_id}\..*")
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", 500_000)   # petits lots : memoire bornee
       .option("failOnDataLoss", "true")
       .load())

bronze = raw.select(
    F.col("value").cast("string").alias("raw_value"),
    F.col("topic").alias("kafka_topic"),          # identifie le fichier d'origine
    F.col("partition").alias("kafka_partition"),
    F.col("offset").alias("kafka_offset"),
    F.col("timestamp").alias("kafka_timestamp"),
    F.lit("MORED v2.0 via Kafka Connect (rejeu simule)").alias("source"),
    F.current_timestamp().alias("ingestion_ts"),
)

query = (bronze.writeStream.format("delta")
         .option("checkpointLocation", f"/lake/checkpoints/bronze_v2/{run_id}")
         .trigger(availableNow=True)
         .start(f"/lake/bronze/mored_v2/{run_id}"))
query.awaitTermination()
spark.stop()
