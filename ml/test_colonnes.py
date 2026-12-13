"""GBTRegressor : variables actuelles contre variables actuelles + colonnes de la table enrichie."""
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import SparkSession

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE))
from test_ml import FEATURES, HOMES, dataset, mae, rmse  # noqa: E402

SEEDS = [42, 7, 123]
# toutes connues a la fin de l'heure t ; jamais la cible
NOUVELLES = ["puissance_mediane", "puissance_min", "puissance_max", "puissance_ecart_type", "puissance_p95",
             "tension_moy", "tension_min", "tension_max", "tension_ecart_type", "nb_sauts_puissance",
             "amplitude_puissance", "facteur_charge", "completude_pct", "nb_puissance_absente",
             "nb_tension_suspecte", "maximum_24h", "variation_1h", "ecart_a_moyenne_24h", "week_end"]


def charger():
    t = pd.read_csv(HERE.parent / "data" / "gold" / "mored_horaire.csv", parse_dates=["heure"])
    data = {}
    for h in HOMES:
        d = dataset(h)
        g = t[t.logement_id == f"APT{h}"].set_index("heure")
        out = d.join(g[NOUVELLES + ["puissance_moy"]], how="left", validate="one_to_one")
        # controle d'alignement : memes lignes, meme puissance a l'heure t
        assert len(out) == len(d) and np.allclose(out.puissance_moy, out.lag0, atol=1e-3), f"APT{h} mal aligne"
        out["week_end"] = out.week_end.astype(float)
        data[h] = out
    return data


def main():
    print(f"{len(NOUVELLES)} colonnes ajoutees", flush=True)
    spark = (SparkSession.builder.master("local[4]").appName("mored-colonnes")
             .config("spark.driver.memory", "2g")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.sparkContext.setCheckpointDir("/tmp/checkpoints")

    def fit_predict(cols, fit, pred, seed):
        med = fit[cols].median()
        asm = VectorAssembler(inputCols=cols, outputCol="features")

        def to_spark(d, label):
            x = d[cols].fillna(med).fillna(0).astype(float).reset_index(drop=True)
            x["label"] = np.asarray(label, dtype=float)
            x["row_id"] = np.arange(len(x))
            return asm.transform(spark.createDataFrame(x).coalesce(1))

        train = to_spark(fit, np.log1p(fit.target) - np.log1p(fit.lag0)).cache()
        # meme reglage que le modele retenu, inchange
        model = GBTRegressor(lossType="absolute", maxDepth=2, maxIter=100, stepSize=0.05,
                             minInstancesPerNode=10, subsamplingRate=0.8, seed=seed,
                             checkpointInterval=10, cacheNodeIds=True).fit(train)
        out = model.transform(to_spark(pred, np.zeros(len(pred)))).select("row_id", "prediction").toPandas()
        train.unpersist()
        z = out.sort_values("row_id").prediction.to_numpy()
        return np.clip(np.expm1(np.log1p(pred.lag0) + z), 0, None)

    variantes = {"actuel": FEATURES, "enrichi": FEATURES + NOUVELLES}
    data = charger()
    rows = []
    for h in HOMES:
        start = time.time()
        tr, va = (data[h][data[h].split == s] for s in ("train", "val"))
        sc = {n: float(np.mean([mae(va.target, fit_predict(c, tr, va, s)) for s in SEEDS]))
              for n, c in variantes.items()}
        rows.append({"APT": h, "heures_val": len(va), "MAE_actuel": sc["actuel"], "MAE_enrichi": sc["enrichi"],
                     "ratio": sc["enrichi"] / sc["actuel"]})
        print(f"validation APT{h} : actuel {sc['actuel']:.2f} | enrichi {sc['enrichi']:.2f} "
              f"| {time.time() - start:.0f} s", flush=True)
        pd.DataFrame(rows).round(4).to_csv(HERE / "validation_colonnes.csv", index=False)
    v = pd.DataFrame(rows)
    moyen, aides = v.ratio.mean(), int((v.ratio < 1).sum())
    retenu = moyen <= 0.98 and aides >= 7
    print(f"VALIDATION : ratio moyen enrichi/actuel = {moyen:.4f} | logements aides = {aides}/10")
    print("DECISION :", "colonnes RETENUES" if retenu else "colonnes NON RETENUES (test non calcule)", flush=True)

    if retenu:
        preds = []
        for h in HOMES:
            d = data[h]
            past, te = d[d.split != "test"], d[d.split == "test"]
            p = pd.DataFrame({"home": h, "y": te.target, "naive": te.lag0})
            for n, c in variantes.items():
                p[n] = np.mean([fit_predict(c, past, te, s) for s in SEEDS], axis=0)
            preds.append(p)
            print(f"test APT{h} : naive {mae(p.y, p.naive):.1f} | actuel {mae(p.y, p.actuel):.1f} "
                  f"| enrichi {mae(p.y, p.enrichi):.1f}", flush=True)
        a = pd.concat(preds)
        print(f"TEST deja consulte, {len(a)} heures, moyenne des predictions de 3 graines")
        for c in ("naive", "actuel", "enrichi"):
            print(f"{c:8s} MAE={mae(a.y, a[c]):6.2f}  RMSE={rmse(a.y, a[c]):6.2f}")
    spark.stop()


if __name__ == "__main__":
    main()
