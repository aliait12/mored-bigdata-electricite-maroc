"""Amelioration de GBTRegressor : UN reglage commun choisi sur la validation, puis evalue sur le test.

Attention : le test avait deja ete consulte avant ce travail ; son score n'est plus totalement independant.
"""
import itertools
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).parent))
from test_ml import FEATURES, HOMES, dataset, mae, matrix, rmse  # noqa: E402

HERE = Path(__file__).parent
GRID = list(itertools.product(["brute", "echelle", "log"], ["squared", "absolute"], [2, 3], [50, 100]))


def target_and_inverse(kind, fit):
    """Retourne (fonction cible, fonction inverse). L'echelle vient uniquement des donnees d'entrainement."""
    if kind == "log":
        return (lambda d: np.log1p(d.target) - np.log1p(d.lag0),
                lambda d, z: np.expm1(np.log1p(d.lag0) + z))
    scale = float((fit.target - fit.lag0).abs().mean()) if kind == "echelle" else 1.0
    return (lambda d: (d.target - d.lag0) / scale,
            lambda d, z: d.lag0 + z * scale)


def main():
    spark = (SparkSession.builder.master("local[4]").appName("mored-gbt")
             .config("spark.driver.memory", "2g")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.sparkContext.setCheckpointDir("/tmp/checkpoints")
    assembler = VectorAssembler(inputCols=FEATURES, outputCol="features")

    def to_spark(d, med, label):
        x = matrix(d, med).astype(float).reset_index(drop=True)
        x["label"] = np.asarray(label, dtype=float)
        x["row_id"] = np.arange(len(x))
        return assembler.transform(spark.createDataFrame(x).coalesce(1))

    def fit_predict(cfg, fit, pred):
        kind, loss, depth, trees = cfg
        forward, inverse = target_and_inverse(kind, fit)
        med = fit[FEATURES].median()
        train = to_spark(fit, med, forward(fit)).cache()
        model = GBTRegressor(lossType=loss, maxDepth=depth, maxIter=trees, stepSize=0.05,
                             minInstancesPerNode=10, subsamplingRate=0.8, seed=42,
                             checkpointInterval=10, cacheNodeIds=True).fit(train)
        # la colonne label de pred est factice (zeros) : la cible n'est jamais transmise
        out = model.transform(to_spark(pred, med, np.zeros(len(pred)))).select("row_id", "prediction").toPandas()
        train.unpersist()
        z = out.sort_values("row_id").prediction.to_numpy()
        return np.clip(inverse(pred, z), 0, None)

    data = {h: dataset(h) for h in HOMES}

    # ---------- Phase 1 : validation uniquement ----------
    rows = []
    for h in HOMES:
        start = time.time()
        tr, va = (data[h][data[h].split == s] for s in ("train", "val"))
        naive = mae(va.target, va.lag0)
        for cfg in GRID:
            p = fit_predict(cfg, tr, va)
            rows.append({"APT": h, "cible": cfg[0], "perte": cfg[1], "profondeur": cfg[2], "arbres": cfg[3],
                         "ratio_naive": mae(va.target, p) / naive,
                         "correction_moyenne": float(np.mean(np.abs(p - va.lag0)))})
        pd.DataFrame(rows).round(4).to_csv(HERE / "validation_gbt.csv", index=False)
        print(f"validation APT{h} terminee en {time.time() - start:.0f} s", flush=True)

    v = pd.DataFrame(rows)
    keys = ["cible", "perte", "profondeur", "arbres"]
    s = v.groupby(keys).agg(ratio_moyen=("ratio_naive", "mean"), pire=("ratio_naive", "max"),
                            correction=("correction_moyenne", "mean")).sort_values("ratio_moyen")
    print("\nVALIDATION : MAE / MAE naive (moyenne des 10 logements, < 1 = mieux)")
    print(s.round(3).to_string())
    k, l, d, n = s.index[0]
    best = (k, l, int(d), int(n))
    print(f"\nREGLAGE RETENU (validation seule) : {best}", flush=True)

    # ---------- Phase 2 : test, pour le seul reglage retenu ----------
    preds, res = [], []
    for h in HOMES:
        d_ = data[h]
        past, te = d_[d_.split != "test"], d_[d_.split == "test"]
        p = pd.DataFrame({"home": h, "y": te.target, "naive": te.lag0, "gbt": fit_predict(best, past, te)})
        preds.append(p)
        res.append({"APT": h, "MAE_naive": mae(p.y, p.naive), "MAE_gbt_ameliore": mae(p.y, p.gbt)})
    r, a = pd.DataFrame(res), pd.concat(preds)
    r.round(3).to_csv(HERE / "resultats_gbt_ameliore.csv", index=False)
    print("\nTEST (deja consulte auparavant)")
    print(r.round(1).to_string(index=False))
    for c in ("naive", "gbt"):
        print(f"{c:6s} MAE={mae(a.y, a[c]):6.1f}  RMSE={rmse(a.y, a[c]):6.1f}")
    a["day"] = a.index.date
    g = a.assign(m=(a.y - a.gbt).abs(), b=(a.y - a.naive).abs()).groupby(["home", "day"])[["m", "b"]].sum()
    idx = np.random.default_rng(0).integers(0, len(g), (2000, len(g)))
    gain = 100 * (1 - g.m.to_numpy()[idx].sum(1) / g.b.to_numpy()[idx].sum(1))
    print(f"gain MAE vs naive {100 * (1 - g.m.sum() / g.b.sum()):.1f} % "
          f"[95 % : {np.percentile(gain, 2.5):.1f} ; {np.percentile(gain, 97.5):.1f}] | "
          f"bat la naive sur {int((r.MAE_gbt_ameliore < r.MAE_naive).sum())}/{len(r)} logements")
    spark.stop()


if __name__ == "__main__":
    main()
