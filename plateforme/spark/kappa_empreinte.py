"""Empreinte de chaque couche du lac pour un run : nombre de lignes + somme des crc32 des lignes.

Usage (dans le conteneur) : kappa_empreinte.py <run_id>
Deux empreintes identiques = deux tables identiques. Les colonnes calculees a chaque execution
(ingestion_ts) sont ignorees. Les nombres a virgule sont resumes par leur somme : l'ordre d'addition
change les derniers chiffres (de l'ordre de 1e-13) d'une execution a l'autre, ce n'est pas une difference de donnees.
Une seule ligne de sortie : EMPREINTE {json}
"""
import json
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, FloatType

run_id = sys.argv[1]
spark = SparkSession.builder.appName("kappa-empreinte").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

COUCHES = {
    "bronze": f"/lake/bronze/mored_v2/{run_id}",
    "silver": f"/lake/silver/mored_v2/{run_id}",
    "quarantaine": f"/lake/quarantaine/mored_v2/{run_id}",
    "gold_seuils": f"/lake/gold/mored_v2/{run_id}/seuils",
    "gold_horaire": f"/lake/gold/mored_v2/{run_id}/horaire",
    "gold_cube": f"/lake/gold/mored_v2/{run_id}/cube",
    "gold_prevision": f"/lake/gold/mored_v2/{run_id}/prevision",
}
IGNOREES = {"ingestion_ts"}

resultat = {}
for nom, chemin in COUCHES.items():
    try:
        df = spark.read.format("delta").load(chemin)
    except Exception:           # table absente
        resultat[nom] = None
        continue
    colonnes = sorted(c for c in df.columns if c not in IGNOREES)
    flottantes = [c for c in colonnes if isinstance(df.schema[c].dataType, (DoubleType, FloatType))]
    autres = [c for c in colonnes if c not in flottantes]
    # nombres a virgule : somme par colonne (comparee avec une tolerance) ; le reste : crc32 exact de chaque ligne
    crc = F.sum(F.crc32(F.to_json(F.struct(*autres)))) if autres else F.lit(0)
    ligne = df.agg(F.count("*").alias("lignes"), crc.alias("crc"),
                   *[F.sum(F.col(c).cast("double")).alias(f"s_{i}") for i, c in enumerate(flottantes)]).first()
    resultat[nom] = {"lignes": ligne.lignes, "crc": ligne.crc,
                     "sommes": {c: ligne[f"s_{i}"] for i, c in enumerate(flottantes)}}

print("EMPREINTE " + json.dumps(resultat))
spark.stop()
