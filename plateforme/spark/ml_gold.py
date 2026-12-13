"""Spark MLlib sur Gold : prevoir la puissance totale du logement dans l'heure suivante.

Usage (dans le conteneur) : ml_gold.py <run_id>
Quatre parties : 1) lire Gold  2) preparer les variables  3) entrainer  4) comparer a la prevision naive.
"""
import sys

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

run_id = sys.argv[1]
spark = SparkSession.builder.appName("ml-gold").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# ---------- 1) lire Gold ----------
table = (spark.read.format("delta").load(f"/lake/gold/mored_v2/{run_id}/prevision")
         .filter(F.col("cible_puissance_h_plus_1").isNotNull()))

# ---------- 2) variables ----------
# le modele apprend le CHANGEMENT par rapport a l'heure en cours, en logarithme (moins sensible aux pics)
table = table.withColumn("label", F.log1p("cible_puissance_h_plus_1") - F.log1p("puissance_h"))
VARIABLES = ["puissance_h", "puissance_h_moins_1", "puissance_h_moins_2", "puissance_h_moins_24",
             "heure_du_jour", "jour_semaine"]
for c in VARIABLES:
    table = table.withColumn(c, F.col(c).cast("double"))

# decoupage dans l'ordre du temps : 70 % apprentissage, 15 % validation, 15 % test
ordonnee = table.withColumn("rang", F.percent_rank().over(Window.orderBy("heure")))
appr = ordonnee.filter(F.col("rang") < 0.70).cache()
valid = ordonnee.filter((F.col("rang") >= 0.70) & (F.col("rang") < 0.85)).cache()
test = ordonnee.filter(F.col("rang") >= 0.85).cache()

# les decalages manquants sont remplaces par la mediane calculee sur l'apprentissage seulement
imputeur = Imputer(strategy="median", inputCols=VARIABLES, outputCols=[f"{c}_ok" for c in VARIABLES])
assembleur = VectorAssembler(inputCols=[f"{c}_ok" for c in VARIABLES], outputCol="features")


def chaine(profondeur, arbres):
    gbt = GBTRegressor(lossType="absolute", maxDepth=profondeur, maxIter=arbres, stepSize=0.05,
                       minInstancesPerNode=10, subsamplingRate=0.8, seed=42)
    return Pipeline(stages=[imputeur, assembleur, gbt])


def en_watts(predictions):
    """Retour du logarithme aux watts, jamais sous zero."""
    return predictions.withColumn(
        "prevue_w", F.greatest(F.expm1(F.log1p("puissance_h") + F.col("prediction")), F.lit(0.0)))


def erreur(df, colonne, mesure):
    return RegressionEvaluator(labelCol="cible_puissance_h_plus_1", predictionCol=colonne,
                               metricName=mesure).evaluate(df)


# ---------- 3) choisir le reglage sur la validation, puis entrainer ----------
scores = {(p, a): erreur(en_watts(chaine(p, a).fit(appr).transform(valid)), "prevue_w", "mae")
          for p in (2, 3) for a in (50, 100)}
meilleur = min(scores, key=scores.get)
print(f"RESULTAT lignes apprentissage={appr.count()} validation={valid.count()} test={test.count()}")
print(f"RESULTAT reglage retenu sur validation : profondeur={meilleur[0]} arbres={meilleur[1]} "
      f"(MAE validation {scores[meilleur]:.1f} W ; naive {erreur(valid, 'puissance_h', 'mae'):.1f} W)", flush=True)
modele = chaine(*meilleur).fit(ordonnee.filter(F.col("rang") < 0.85))

# ---------- 4) comparer a la prevision naive (la prochaine heure = l'heure en cours) ----------
resultat = en_watts(modele.transform(test))
for nom, colonne in (("naive", "puissance_h"), ("GBTRegressor", "prevue_w")):
    print(f"RESULTAT test {nom:12s} MAE={erreur(resultat, colonne, 'mae'):.1f} W "
          f"RMSE={erreur(resultat, colonne, 'rmse'):.1f} W")

resultat.select("composant", "logement", "heure", "puissance_h",
                F.col("cible_puissance_h_plus_1").alias("reelle_h_plus_1_w"), "prevue_w") \
    .write.format("delta").mode("overwrite").save(f"/lake/gold/mored_v2/{run_id}/predictions")
modele.write().overwrite().save(f"/lake/modeles/gbt_puissance/{run_id}")
print("RESULTAT predictions et modele enregistres")
spark.stop()
