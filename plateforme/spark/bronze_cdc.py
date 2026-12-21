"""CDC : topic Debezium (table PostgreSQL des clients fictifs) -> Delta Bronze.

Usage (dans le conteneur) : bronze_cdc.py [--continu]
Sans option : lit tout ce qui est arrive depuis le dernier passage puis s'arrete (checkpoint).
Avec --continu : reste allume et ecrit les nouveaux changements toutes les 10 secondes (Ctrl+C pour arreter).
Bronze garde le message tel que recu ; l'operation (c, u, d, r) et l'identifiant sont copies a part pour la lecture.
"""
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

TOPIC = "cdc.public.clients"          # <topic.prefix>.<schema>.<table>
continu = "--continu" in sys.argv[1:]
spark = SparkSession.builder.appName("bronze-cdc").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .option("failOnDataLoss", "true")
       .load())

valeur = F.col("value").cast("string")
bronze = raw.select(
    F.col("key").cast("string").alias("raw_key"),
    valeur.alias("raw_value"),
    # c = INSERT, u = UPDATE, d = DELETE, r = lecture initiale (snapshot)
    F.get_json_object(valeur, "$.op").alias("operation"),
    F.coalesce(F.get_json_object(valeur, "$.after.id"),
               F.get_json_object(valeur, "$.before.id")).cast("int").alias("client_id"),
    (F.get_json_object(valeur, "$.ts_ms").cast("long") / 1000).cast("timestamp").alias("changement_ts"),
    F.col("topic").alias("kafka_topic"),
    F.col("partition").alias("kafka_partition"),
    F.col("offset").alias("kafka_offset"),
    F.col("timestamp").alias("kafka_timestamp"),
    F.lit("PostgreSQL clients fictifs via Debezium (CDC)").alias("source"),
    F.current_timestamp().alias("ingestion_ts"),
)

ecriture = (bronze.writeStream.format("delta")
            .option("checkpointLocation", "/lake/checkpoints/bronze_cdc/clients"))
ecriture = ecriture.trigger(processingTime="10 seconds") if continu else ecriture.trigger(availableNow=True)
query = ecriture.start("/lake/bronze/cdc/clients")
query.awaitTermination()
n = spark.read.format("delta").load("/lake/bronze/cdc/clients").count()
print(f"RESULTAT bronze CDC : {n} changements dans /lake/bronze/cdc/clients", flush=True)
spark.stop()
