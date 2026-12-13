"""Controle la table Bronze contre ce qui a ete envoye ; sort en erreur au moindre ecart."""
import hashlib
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

run_id, expected, expected_hash = sys.argv[1], int(sys.argv[2]), sys.argv[3]
spark = SparkSession.builder.appName("verifier").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.format("delta").load(f"/lake/bronze/{run_id}")

rows = df.count()
positions = df.select("kafka_partition", "kafka_offset").distinct().count()
nulls = df.filter(F.col("raw_value").isNull() | F.col("ingestion_ts").isNull() | F.col("source").isNull()).count()
values = sorted(r.raw_value for r in df.select("raw_value").collect())  # petit echantillon de test uniquement
digest = hashlib.sha256("\n".join(values).encode()).hexdigest()

print(f"RESULTAT lignes={rows} attendues={expected} positions_kafka_uniques={positions} "
      f"champs_nuls={nulls} contenu_identique={digest == expected_hash}")
spark.stop()
sys.exit(0 if (rows == positions == expected and nulls == 0 and digest == expected_hash) else 1)
