"""Compare la table Bronze aux fichiers envoyes, topic par topic ; erreur au moindre ecart."""
import json
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

run_id, attendu = sys.argv[1], json.loads(sys.argv[2])   # {topic: [lignes, somme des crc32]}
spark = SparkSession.builder.appName("verifier-v2").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.format("delta").load(f"/lake/bronze/mored_v2/{run_id}")

lus = {r.kafka_topic: r for r in df.groupBy("kafka_topic").agg(
    F.count("*").alias("lignes"), F.sum(F.crc32(F.col("raw_value"))).alias("crc"),
    F.countDistinct("kafka_partition", "kafka_offset").alias("positions")).collect()}
ecarts = [t for t, (n, crc) in attendu.items()
          if t not in lus or lus[t].lignes != n or lus[t].positions != n or lus[t].crc != crc]
ecarts += [t for t in lus if t not in attendu]
total, total_attendu = sum(r.lignes for r in lus.values()), sum(n for n, _ in attendu.values())
print(f"RESULTAT lignes={total} attendues={total_attendu} topics={len(lus)}/{len(attendu)} "
      f"topics_avec_ecart={len(ecarts)} {ecarts[:3]}")
spark.stop()
sys.exit(1 if ecarts else 0)
