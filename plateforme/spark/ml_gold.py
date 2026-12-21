"""Spark MLlib sur Gold : prevoir la puissance totale du logement dans l'heure suivante.

Usage (dans le conteneur) : ml_gold.py <run_id> [--pas 0.05] [--profondeurs 2,3] [--arbres 50,100]
Quatre parties : 1) lire Gold  2) preparer les variables  3) entrainer  4) comparer a la prevision naive.
Si le serveur MLflow repond (variable MLFLOW_TRACKING_URI), les reglages, la MAE et la RMSE y sont enregistres.
"""
import argparse
import os
import urllib.request

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

parser = argparse.ArgumentParser()
parser.add_argument("run_id")
parser.add_argument("--pas", type=float, default=0.05, help="stepSize du GBT (taux d'apprentissage)")
parser.add_argument("--profondeurs", default="2,3", help="profondeurs essayees sur la validation")
parser.add_argument("--arbres", default="50,100", help="nombres d'arbres essayes sur la validation")
args = parser.parse_args()
run_id = args.run_id
PROFONDEURS = [int(x) for x in args.profondeurs.split(",")]
ARBRES = [int(x) for x in args.arbres.split(",")]
REGLAGES_FIXES = {"lossType": "absolute", "stepSize": args.pas, "minInstancesPerNode": 10,
                  "subsamplingRate": 0.8, "seed": 42}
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
    gbt = GBTRegressor(maxDepth=profondeur, maxIter=arbres, **REGLAGES_FIXES)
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
          for p in PROFONDEURS for a in ARBRES}
meilleur = min(scores, key=scores.get)
print(f"RESULTAT lignes apprentissage={appr.count()} validation={valid.count()} test={test.count()}")
print(f"RESULTAT reglage retenu sur validation : profondeur={meilleur[0]} arbres={meilleur[1]} "
      f"(MAE validation {scores[meilleur]:.1f} W ; naive {erreur(valid, 'puissance_h', 'mae'):.1f} W)", flush=True)
modele = chaine(*meilleur).fit(ordonnee.filter(F.col("rang") < 0.85))

# ---------- 4) comparer a la prevision naive (la prochaine heure = l'heure en cours) ----------
resultat = en_watts(modele.transform(test))
mesures = {}
for nom, colonne in (("naive", "puissance_h"), ("GBTRegressor", "prevue_w")):
    mesures[nom] = {m: erreur(resultat, colonne, m) for m in ("mae", "rmse")}
    print(f"RESULTAT test {nom:12s} MAE={mesures[nom]['mae']:.1f} W RMSE={mesures[nom]['rmse']:.1f} W")

resultat.select("composant", "logement", "heure", "puissance_h",
                F.col("cible_puissance_h_plus_1").alias("reelle_h_plus_1_w"), "prevue_w") \
    .write.format("delta").mode("overwrite").save(f"/lake/gold/mored_v2/{run_id}/predictions")
modele.write().overwrite().save(f"/lake/modeles/gbt_puissance/{run_id}")
print("RESULTAT predictions et modele enregistres")


# ---------- 5) suivi MLflow : reglages, MAE et RMSE de cet essai ----------
def serveur_mlflow():
    uri = os.environ.get("MLFLOW_TRACKING_URI", "")
    if not uri.startswith("http"):
        return None
    try:
        with urllib.request.urlopen(uri.rstrip("/") + "/health", timeout=5):
            return uri
    except OSError:
        return None


try:
    import mlflow
except ImportError:          # image construite avant l'ajout de MLflow : relancer avec --build
    mlflow = None
uri = serveur_mlflow()
if uri is None or mlflow is None:
    print("RESULTAT MLflow " + ("non joignable" if uri is None else "absent de l'image (relancer avec --build)")
          + " : essai non enregistre")
else:
    mlflow.set_tracking_uri(uri)
    mlflow.set_experiment("mored_prevision_heure_suivante")
    with mlflow.start_run(run_name=os.environ.get("MLFLOW_RUN_NAME") or f"{run_id} pas={args.pas}") as essai:
        mlflow.log_params({"run_id_bronze": run_id, "modele": "GBTRegressor", **REGLAGES_FIXES,
                           "profondeurs_essayees": args.profondeurs, "arbres_essayes": args.arbres,
                           "maxDepth": meilleur[0], "maxIter": meilleur[1],
                           "variables": ",".join(VARIABLES), "decoupage": "chronologique 70/15/15",
                           "lignes_apprentissage": appr.count(), "lignes_validation": valid.count(),
                           "lignes_test": test.count()})
        mlflow.log_metrics({"mae": mesures["GBTRegressor"]["mae"], "rmse": mesures["GBTRegressor"]["rmse"],
                            "mae_naive": mesures["naive"]["mae"], "rmse_naive": mesures["naive"]["rmse"],
                            "mae_validation": scores[meilleur],
                            "gain_mae_vs_naive_pct": 100 * (1 - mesures["GBTRegressor"]["mae"]
                                                            / mesures["naive"]["mae"])})
        for (p, a), v in scores.items():
            mlflow.log_metric(f"mae_validation_p{p}_a{a}", v)
        mlflow.set_tags({"chemin_modele": f"/lake/modeles/gbt_puissance/{run_id}",
                         "chemin_predictions": f"/lake/gold/mored_v2/{run_id}/predictions"})
    print(f"RESULTAT MLflow : essai {essai.info.run_id} enregistre dans l'experience mored_prevision_heure_suivante")
spark.stop()
