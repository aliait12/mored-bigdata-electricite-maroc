"""Test preliminaire (scikit-learn, PAS Spark MLlib) : prevoir la puissance moyenne de l'heure suivante."""
from pathlib import Path

import numpy as np
import pandas as pd

DATA = Path(__file__).resolve().parents[1] / "data" / "mored" / "wp"
HOMES = [1, 2, 3, 4, 5, 6, 8, 9, 11, 12]  # APT7 ecarte, APT10 = copie d'APT12
STEP = {h: 10 if h <= 5 else 5 for h in HOMES}
FEATURES = ["lag0", "lag1", "lag2", "lag23", "lag167", "mean3", "mean24", "std24",
            "hour_sin", "hour_cos", "dow"]


def hourly(home):
    df = pd.read_csv(DATA / f"APT{home}.csv")
    df["timestamp"] = pd.to_datetime(df["timestamp"], format="%d/%m/%Y %H:%M:%S")
    df = df.drop_duplicates("timestamp")
    # puissance absente/negative ou tension impossible retiree ; tension absente toleree
    bad = df.real_power.isna() | (df.real_power < 0) | (df.Vrms == 0) | (df.Vrms > 260)
    s = df[~bad].set_index("timestamp").real_power.resample("1h").agg(["mean", "count"])
    return s["mean"].where(s["count"] >= 0.9 * 3600 / STEP[home])  # heure < 90 % = absente


def dataset(home):
    y = hourly(home)  # index horaire regulier : un trou reste NaN
    X = pd.DataFrame(index=y.index)
    # A l'instant de prevision, l'heure t est terminee ; la cible est t+1.
    for lag in (0, 1, 2, 23, 167):
        X[f"lag{lag}"] = y.shift(lag)
    X["mean3"] = y.rolling(3, min_periods=2).mean()
    X["mean24"] = y.rolling(24, min_periods=18).mean()
    X["std24"] = y.rolling(24, min_periods=18).std()
    target_time = y.index + pd.Timedelta(hours=1)
    X["hour_sin"] = np.sin(2 * np.pi * target_time.hour / 24)
    X["hour_cos"] = np.cos(2 * np.pi * target_time.hour / 24)
    X["dow"] = target_time.dayofweek
    X["target"] = y.shift(-1)
    X["home"] = home
    # memes lignes pour toutes les methodes
    X = X.dropna(subset=["target", "lag0", "lag23", "mean24"])
    n = len(X)
    X["split"] = np.select([np.arange(n) < int(0.70 * n), np.arange(n) < int(0.85 * n)],
                           ["train", "val"], "test")
    return X


def models():
    # import local : test_spark.py reutilise la preparation sans avoir besoin de scikit-learn
    from sklearn.ensemble import GradientBoostingRegressor
    from sklearn.linear_model import Ridge
    out = {"Ridge": lambda: Ridge(alpha=10.0)}
    for loss in ("squared_error", "absolute_error"):
        for depth in (2, 3):
            for trees in (50, 150):
                out[f"GBT {loss} d={depth} n={trees}"] = lambda l=loss, d=depth, t=trees: GradientBoostingRegressor(
                    loss=l, max_depth=d, n_estimators=t, learning_rate=0.05,
                    min_samples_leaf=10, subsample=0.8, random_state=42)
    return out


def matrix(d, med):
    return d[FEATURES].fillna(med).fillna(0)  # medianes calculees sur le passe uniquement


def fit_predict(make, fit, pred):
    """Modele sur l'ecart a la derniere valeur : cible = y(t+1) - y(t)."""
    med = fit[FEATURES].median()
    m = make().fit(matrix(fit, med), fit.target - fit.lag0)
    return np.clip(pred.lag0 + m.predict(matrix(pred, med)), 0, None)


def mae(y, p):
    return float(np.mean(np.abs(y - p)))


def rmse(y, p):
    return float(np.sqrt(np.mean((y - p) ** 2)))


def main():
    data = {h: dataset(h) for h in HOMES}
    rows, preds = [], []
    for h, d in data.items():
        tr, va, te = (d[d.split == s] for s in ("train", "val", "test"))
        # choix du modele sur la validation uniquement
        scores = {name: mae(va.target, fit_predict(mk, tr, va)) for name, mk in models().items()}
        best = min(scores, key=scores.get)
        past = d[d.split != "test"]
        p = pd.DataFrame({"home": h, "y": te.target,
                          "naive": te.lag0, "veille": te.lag23, "moy24": te.mean24,
                          "gbt_ou_ridge": fit_predict(models()[best], past, te)})
        preds.append(p)
        rows.append({"APT": h, "train": len(tr), "val": len(va), "test": len(te), "moyenne_test": te.target.mean(),
                     **{f"MAE_{c}": mae(p.y, p[c]) for c in ("naive", "veille", "moy24", "gbt_ou_ridge")},
                     **{f"RMSE_{c}": rmse(p.y, p[c]) for c in ("naive", "gbt_ou_ridge")},
                     "modele": best})
    r = pd.DataFrame(rows)
    pd.set_option("display.width", 250)
    print(r.round(1).to_string(index=False))
    a = pd.concat(preds)
    print(f"\nGLOBAL (test, {len(a)} heures)")
    for c in ("naive", "veille", "moy24", "gbt_ou_ridge"):
        print(f"{c:14s} MAE={mae(a.y, a[c]):6.1f}  RMSE={rmse(a.y, a[c]):6.1f}")
    base = r[["MAE_naive", "MAE_veille", "MAE_moy24"]]
    print("\nLogements ou le modele bat la naive (MAE):", int((r.MAE_gbt_ou_ridge < r.MAE_naive).sum()), "/", len(r))
    print("Logements ou le modele bat les 3 references (MAE):",
          int((r.MAE_gbt_ou_ridge < base.min(axis=1)).sum()), "/", len(r))
    print("Gain MAE median vs naive: %.1f %%" % (100 * (1 - r.MAE_gbt_ou_ridge / r.MAE_naive)).median())
    # incertitude : reechantillonnage par (logement, jour) du gain global face a chaque reference
    a["day"] = a.index.date
    rng = np.random.default_rng(0)
    for c in ("naive", "veille", "moy24"):
        g = a.assign(m=(a.y - a.gbt_ou_ridge).abs(), b=(a.y - a[c]).abs()).groupby(["home", "day"])[["m", "b"]].sum()
        idx = rng.integers(0, len(g), (2000, len(g)))
        gain = 100 * (1 - g.m.to_numpy()[idx].sum(1) / g.b.to_numpy()[idx].sum(1))
        print(f"Gain MAE global vs {c}: {100 * (1 - g.m.sum() / g.b.sum()):.1f} % "
              f"[intervalle 95 % : {np.percentile(gain, 2.5):.1f} ; {np.percentile(gain, 97.5):.1f}]")
    r.round(3).to_csv(Path(__file__).with_name("resultats_test.csv"), index=False)


if __name__ == "__main__":
    main()
