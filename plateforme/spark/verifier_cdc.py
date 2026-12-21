"""Verifie que l'INSERT, l'UPDATE et le DELETE d'un client de test sont dans Bronze ; erreur sinon.

Usage (dans le conteneur) : verifier_cdc.py <email du client de test>
Sans argument : affiche seulement le contenu de la table Bronze CDC.
"""
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("verifier-cdc").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.format("delta").load("/lake/bronze/cdc/clients")

for r in df.groupBy("operation").count().orderBy("operation").collect():
    print(f"RESULTAT operation {r['operation']} : {r['count']} message(s)")

lisible = df.select(
    "kafka_offset", "operation", "client_id",
    F.get_json_object("raw_value", "$.before.email").alias("email_avant"),
    F.get_json_object("raw_value", "$.after.email").alias("email_apres"),
    F.get_json_object("raw_value", "$.before.ville").alias("ville_avant"),
    F.get_json_object("raw_value", "$.after.ville").alias("ville_apres"),
    "changement_ts", "ingestion_ts").orderBy("kafka_offset")

if len(sys.argv) < 2:
    lisible.show(50, truncate=False)
    spark.stop()
    sys.exit(0)

email = sys.argv[1]
test = lisible.filter((F.col("email_avant") == email) | (F.col("email_apres") == email))
test.show(truncate=False)
vues = {r.operation for r in test.collect()}
manque = [nom for op, nom in (("c", "INSERT"), ("u", "UPDATE"), ("d", "DELETE")) if op not in vues]
print(f"RESULTAT client de test {email} : INSERT={'c' in vues} UPDATE={'u' in vues} DELETE={'d' in vues}"
      + (f" ; manquant : {', '.join(manque)}" if manque else ""), flush=True)
spark.stop()
sys.exit(1 if manque else 0)
