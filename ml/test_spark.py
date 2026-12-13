"""Meme test que test_ml.py (memes donnees, variables et periodes), avec Spark MLlib."""
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).parent))
from test_ml import FEATURES, HOMES, dataset, mae, matrix, rmse  # noqa: E402


def models():
    out = {"Ridge": lambda n: LinearRegression(
        labelCol="delta", regParam=10.0 / n, elasticNetParam=0.0, standardization=False, solver="normal")}
    for loss in ("squared", "absolute"):
        for depth in (2, 3):
            for trees in (50, 150):
                out[f"GBT {loss} d={depth} n={trees}"] = lambda n, l=loss, d=depth, t=trees: GBTRegressor(
                    labelCol="delta", lossType=l, maxDepth=d, maxIter=t, stepSize=0.05,
                    minInstancesPerNode=10, subsamplingRate=0.8, seed=42, checkpointInterval=10,
                    cacheNodeIds=True)
    return out


def main():
    spark = (SparkSession.builder.master("local[4]").appName("mored-test")
             .config("spark.driver.memory", "2g")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.sparkContext.setCheckpointDir("/tmp/checkpoints")
    assembler = VectorAssembler(inputCols=FEATURES, outputCol="features")

    def to_spark(d, med):
        x = matrix(d, med).astype(float).reset_index(drop=True)
        x["delta"] = (d.target - d.lag0).to_numpy()
        x["row_id"] = np.arange(len(x))
        return assembler.transform(spark.createDataFrame(x).coalesce(1))

    def fit_predict(make, fit, pred):
        med = fit[FEATURES].median()
        train = to_spark(fit, med).cache()
        model = make(len(fit)).fit(train)
        out = model.transform(to_spark(pred, med)).select("row_id", "prediction").toPandas()
        train.unpersist()
        delta = out.sort_values("row_id").prediction.to_numpy()
        return np.clip(pred.lag0 + delta, 0, None)

    rows, preds = [], []
    for h in HOMES:
        start = time.time()
        d = dataset(h)
        tr, va, te = (d[d.split == s] for s in ("train", "val", "test"))
        scores = {name: mae(va.target, fit_predict(mk, tr, va)) for name, mk in models().items()}
        best = min(scores, key=scores.get)  # choix sur la validation uniquement
        past = d[d.split != "test"]
        p = pd.DataFrame({"home": h, "y": te.target, "naive": te.lag0,
                          "spark": fit_predict(models()[best], past, te)})
        # GBTRegressor seul (meilleur GBT en validation) : c'est le modele demande par le cahier des charges
        best_gbt = min((n for n in scores if n.startswith("GBT")), key=scores.get)
        p["gbt_seul"] = p.spark if best == best_gbt else fit_predict(models()[best_gbt], past, te)
        preds.append(p)
        rows.append({"APT": h, "test": len(te), "MAE_naive": mae(p.y, p.naive),
                     "MAE_spark": mae(p.y, p.spark), "MAE_gbt_seul": mae(p.y, p.gbt_seul),
                     "modele": best, "gbt": best_gbt})
        print(f"APT{h}: {best} | MAE naive {rows[-1]['MAE_naive']:.1f} | spark {rows[-1]['MAE_spark']:.1f} "
              f"| gbt seul {rows[-1]['MAE_gbt_seul']:.1f} | {time.time() - start:.0f} s", flush=True)
        pd.DataFrame(rows).round(3).to_csv(Path(__file__).with_name("resultats_spark.csv"), index=False)

    r, a = pd.DataFrame(rows), pd.concat(preds)
    print(f"\nGLOBAL (test, {len(a)} heures)")
    for c in ("naive", "spark", "gbt_seul"):
        print(f"{c:9s} MAE={mae(a.y, a[c]):6.1f}  RMSE={rmse(a.y, a[c]):6.1f}")
    a["day"] = a.index.date
    for c in ("spark", "gbt_seul"):
        g = a.assign(m=(a.y - a[c]).abs(), b=(a.y - a.naive).abs()).groupby(["home", "day"])[["m", "b"]].sum()
        idx = np.random.default_rng(0).integers(0, len(g), (2000, len(g)))
        gain = 100 * (1 - g.m.to_numpy()[idx].sum(1) / g.b.to_numpy()[idx].sum(1))
        print(f"{c}: gain MAE vs naive {100 * (1 - g.m.sum() / g.b.sum()):.1f} % "
              f"[95 % : {np.percentile(gain, 2.5):.1f} ; {np.percentile(gain, 97.5):.1f}] | "
              f"bat la naive sur {int((r[f'MAE_{c}'] < r.MAE_naive).sum())}/{len(r)} logements")
    spark.stop()


if __name__ == "__main__":
    main()
