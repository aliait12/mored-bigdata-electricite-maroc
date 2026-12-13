"""APT1 a APT6 (Sale, selon le README de MORED) : GBTRegressor avec et sans meteo.

Hypotheses : horodatages MORED en GMT+1 (declare dans dataset.yaml) ; meme point meteo pour les six logements.
Meteo : Open-Meteo (reanalyse), https://open-meteo.com
"""
import json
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
from test_ml import FEATURES, dataset, mae, rmse  # noqa: E402

HOMES = [1, 2, 3, 4, 5, 6]
SEEDS = [42, 7, 123]
METEO = ["temp", "humidite", "vent", "rayonnement", "temp_moy24"]


def meteo():
    h = json.loads((HERE.parent / "data" / "meteo" / "sale_2020.json").read_text(encoding="utf-8"))["hourly"]
    w = pd.DataFrame({"temp": h["temperature_2m"], "humidite": h["relative_humidity_2m"],
                      "vent": h["wind_speed_10m"], "rayonnement": h["shortwave_radiation"]},
                     index=pd.to_datetime(h["time"]))
    w["temp_moy24"] = w.temp.rolling(24, min_periods=18).mean()
    return w


def avec_meteo(home, w):
    """La ligne t (heure locale) predit a t+1h locale, soit t en UTC : on prend la meteo UTC datee t."""
    d = dataset(home)
    out = d.join(w, how="left")
    manque = int(out[METEO].isna().any(axis=1).sum())
    assert len(out) == len(d) and manque == 0, f"APT{home} : meteo manquante sur {manque} lignes"
    return out


def main():
    spark = (SparkSession.builder.master("local[4]").appName("mored-meteo")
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
        # reglage retenu precedemment (cible log, perte absolue, profondeur 2, 100 arbres), inchange
        model = GBTRegressor(lossType="absolute", maxDepth=2, maxIter=100, stepSize=0.05,
                             minInstancesPerNode=10, subsamplingRate=0.8, seed=seed,
                             checkpointInterval=10, cacheNodeIds=True).fit(train)
        out = model.transform(to_spark(pred, np.zeros(len(pred)))).select("row_id", "prediction").toPandas()
        train.unpersist()
        z = out.sort_values("row_id").prediction.to_numpy()
        return np.clip(np.expm1(np.log1p(pred.lag0) + z), 0, None)

    variantes = {"sans": FEATURES, "avec": FEATURES + METEO}
    w = meteo()
    data = {h: avec_meteo(h, w) for h in HOMES}

    rows = []
    for h in HOMES:
        start = time.time()
        tr, va = (data[h][data[h].split == s] for s in ("train", "val"))
        scores = {n: float(np.mean([mae(va.target, fit_predict(c, tr, va, s)) for s in SEEDS]))
                  for n, c in variantes.items()}
        rows.append({"APT": h, "heures_val": len(va), "MAE_sans": scores["sans"], "MAE_avec": scores["avec"],
                     "ratio": scores["avec"] / scores["sans"]})
        print(f"validation APT{h} : sans {scores['sans']:.2f} | avec {scores['avec']:.2f} "
              f"| {time.time() - start:.0f} s", flush=True)
    v = pd.DataFrame(rows)
    v.round(4).to_csv(HERE / "validation_meteo.csv", index=False)
    moyen, aides = v.ratio.mean(), int((v.ratio < 1).sum())
    retenue = moyen <= 0.98 and aides >= 4
    print(f"\nVALIDATION : ratio moyen avec/sans = {moyen:.4f} | logements aides = {aides}/6")
    print("DECISION :", "meteo RETENUE" if retenue else "meteo NON RETENUE (test non calcule)", flush=True)

    if retenue:
        preds = []
        for h in HOMES:
            d = data[h]
            past, te = d[d.split != "test"], d[d.split == "test"]
            p = pd.DataFrame({"home": h, "y": te.target, "naive": te.lag0})
            for n, c in variantes.items():
                p[n] = np.mean([fit_predict(c, past, te, s) for s in SEEDS], axis=0)
            preds.append(p)
            print(f"test APT{h} : naive {mae(p.y, p.naive):.1f} | sans {mae(p.y, p.sans):.1f} "
                  f"| avec {mae(p.y, p.avec):.1f}", flush=True)
        a = pd.concat(preds)
        print(f"\nTEST deja consulte, {len(a)} heures, moyenne des predictions de 3 graines")
        for c in ("naive", "sans", "avec"):
            print(f"{c:6s} MAE={mae(a.y, a[c]):6.2f}  RMSE={rmse(a.y, a[c]):6.2f}")
    spark.stop()


if __name__ == "__main__":
    main()
