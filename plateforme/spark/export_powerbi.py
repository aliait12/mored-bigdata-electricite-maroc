"""Exporte les tables Gold en CSV pour Power BI (separateur ; et virgule decimale, format francais).

Usage (dans le conteneur) : export_powerbi.py <run_id>   ->  data/powerbi/*.csv sur le PC
"""
import sys

from pyspark.sql import SparkSession

run_id = sys.argv[1]
spark = SparkSession.builder.appName("export-powerbi").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

for table in ("horaire", "cube", "prevision", "predictions"):
    df = spark.read.format("delta").load(f"/lake/gold/mored_v2/{run_id}/{table}")
    # tables agregees, assez petites pour etre rassemblees en un seul fichier
    d = df.toPandas()
    d.to_csv(f"/export/{table}.csv", index=False, sep=";", decimal=",", encoding="utf-8-sig",
             date_format="%Y-%m-%d %H:%M:%S")
    print(f"RESULTAT {table}.csv : {len(d)} lignes, {len(d.columns)} colonnes")
spark.stop()
