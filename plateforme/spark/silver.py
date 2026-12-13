"""Bronze -> Silver : typage, regles de qualite, quarantaine, controles Great Expectations.

Usage (dans le conteneur) : silver.py <run_id de la table Bronze>
Silver = lignes utilisables. Quarantaine = lignes ecartees, avec leur motif. Rien n'est supprime de Bronze.
"""
import sys

import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

PUISSANCE_MAX_W = 5000          # limite declaree pour le compteur (metadonnees MORED)
TENSION_V = (180, 260)          # plage plausible ; alerte seulement, la ligne est gardee

run_id = sys.argv[1]
spark = SparkSession.builder.appName("silver-v2").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
bronze = spark.read.format("delta").load(f"/lake/bronze/mored_v2/{run_id}")

morceaux = F.split("raw_value", ",")
topic = F.split("kafka_topic", r"\.")          # mored.v2.<run>.<composant>.p<nn>.<appareil>
typees = bronze.select(
    F.upper(topic[3]).alias("composant"),
    F.regexp_replace(topic[4], "^p", "").cast("int").alias("logement"),
    topic[5].alias("appareil"),
    F.size(morceaux).alias("nb_champs"),
    F.col("raw_value").startswith("timestamp,").alias("est_entete"),
    F.try_to_timestamp(F.try_element_at(morceaux, F.lit(1))).alias("ts"),
    F.try_element_at(morceaux, F.lit(2)).try_cast("double").alias("tension_v"),
    F.try_element_at(morceaux, F.lit(3)).try_cast("double").alias("puissance_w"),
    F.try_element_at(morceaux, F.lit(4)).try_cast("int").alias("quality_flag"),
    "raw_value", "source", "ingestion_ts", "kafka_topic", "kafka_offset",
)
# NaN est une valeur absente, pas un nombre
typees = typees.replace(float("nan"), None, subset=["tension_v", "puissance_w"])

rang = F.row_number().over(Window.partitionBy("composant", "logement", "appareil", "ts").orderBy("kafka_offset"))
motif = (F.when(F.col("est_entete"), "entete")
         .when(F.col("nb_champs") != 4, "ligne_mal_formee")
         .when(F.col("ts").isNull(), "date_invalide")
         .when(F.col("puissance_w").isNull(), "puissance_absente")
         .when(F.col("puissance_w") < 0, "puissance_negative")
         .when(F.col("puissance_w") > PUISSANCE_MAX_W, "puissance_hors_limite")
         .when(F.col("quality_flag").isNull() | (F.col("quality_flag") != 0), "signalee_par_les_auteurs"))
etiquetees = typees.withColumn("motif", motif)
candidates = etiquetees.filter(F.col("motif").isNull())
classees = candidates.withColumn("rang", rang)

silver = classees.filter(F.col("rang") == 1).select(
    "composant", "logement", "appareil", "ts", "tension_v", "puissance_w", "quality_flag",
    "source", "ingestion_ts", "kafka_topic", "kafka_offset")
rejets = (etiquetees.filter(F.col("motif").isNotNull())
          .select("motif", "composant", "logement", "appareil", "raw_value", "kafka_topic", "kafka_offset")
          .unionByName(classees.filter(F.col("rang") > 1).withColumn("motif", F.lit("doublon"))
                       .select("motif", "composant", "logement", "appareil", "raw_value",
                               "kafka_topic", "kafka_offset")))

silver.write.format("delta").mode("overwrite").partitionBy("appareil").save(f"/lake/silver/mored_v2/{run_id}")
rejets.write.format("delta").mode("overwrite").save(f"/lake/quarantaine/mored_v2/{run_id}")

lu_silver = spark.read.format("delta").load(f"/lake/silver/mored_v2/{run_id}")
lu_rejets = spark.read.format("delta").load(f"/lake/quarantaine/mored_v2/{run_id}")
n_bronze, n_silver, n_rejets = bronze.count(), lu_silver.count(), lu_rejets.count()
print(f"RESULTAT bronze={n_bronze} silver={n_silver} quarantaine={n_rejets} "
      f"total_coherent={n_bronze == n_silver + n_rejets}", flush=True)
for r in lu_rejets.groupBy("motif").count().orderBy("motif").collect():
    print(f"RESULTAT rejet {r['motif']} = {r['count']}", flush=True)

# ---------- Great Expectations sur la table Silver ----------
contexte = gx.get_context(mode="ephemeral")
definition = (contexte.data_sources.add_spark(name="spark")
              .add_dataframe_asset(name="silver").add_batch_definition_whole_dataframe("tout"))
lot = definition.get_batch(batch_parameters={"dataframe": lu_silver})
bloquants = [
    gxe.ExpectColumnValuesToNotBeNull(column="ts"),
    gxe.ExpectColumnValuesToNotBeNull(column="puissance_w"),
    gxe.ExpectColumnValuesToBeBetween(column="puissance_w", min_value=0, max_value=PUISSANCE_MAX_W),
    gxe.ExpectColumnValuesToBeInSet(column="quality_flag", value_set=[0]),
    gxe.ExpectCompoundColumnsToBeUnique(column_list=["composant", "logement", "appareil", "ts"]),
]
alertes = [gxe.ExpectColumnValuesToBeBetween(column="tension_v", min_value=TENSION_V[0],
                                             max_value=TENSION_V[1], mostly=0.999)]
echecs = 0
for niveau, attentes in (("bloquant", bloquants), ("alerte", alertes)):
    for attente in attentes:
        r = lot.validate(attente)
        echecs += niveau == "bloquant" and not r.success
        print(f"RESULTAT controle {niveau} {type(attente).__name__} "
              f"{getattr(attente, 'column', '')} : {'OK' if r.success else 'ECHEC'} "
              f"(valeurs en defaut : {r.result.get('unexpected_count', 'n/a')})", flush=True)
spark.stop()
sys.exit(1 if echecs or n_bronze != n_silver + n_rejets else 0)
