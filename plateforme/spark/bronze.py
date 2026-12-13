"""Kafka -> Delta Bronze : le message est garde tel que recu, avec source et horodatage d'ingestion."""
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

topic, run_id = sys.argv[1], sys.argv[2]
source = sys.argv[3] if len(sys.argv) > 3 else "MORED/WP (rejeu simulé)"
spark = SparkSession.builder.appName("bronze").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", topic)
       .option("startingOffsets", "earliest")
       .option("failOnDataLoss", "true")
       .load())

bronze = raw.select(
    F.col("key").cast("string").alias("kafka_key"),
    F.col("value").cast("string").alias("raw_value"),
    F.col("topic").alias("kafka_topic"),
    F.col("partition").alias("kafka_partition"),
    F.col("offset").alias("kafka_offset"),
    F.col("timestamp").alias("kafka_timestamp"),
    F.lit(source).alias("source"),
    F.current_timestamp().alias("ingestion_ts"),
)

# availableNow : traite ce qui est disponible puis s'arrete (pratique pour le test)
query = (bronze.writeStream.format("delta")
         .option("checkpointLocation", f"/lake/checkpoints/bronze/{run_id}")
         .trigger(availableNow=True)
         .start(f"/lake/bronze/{run_id}"))
query.awaitTermination()
spark.stop()
