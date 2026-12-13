"""MORED v2.0 : a partir de la consommation totale (Mains), l'appareil est-il allume ? (essai preliminaire)

Lit l'archive sans l'extraire. Etiquette : puissance mesuree de l'appareil au-dessus d'un seuil.
Decoupage chronologique 70 / 30 par logement et appareil. Aucun reglage d'apres le test.
"""
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import f1_score

RACINE = Path(__file__).resolve().parents[1]
ARCHIVE = RACINE / "data" / "mored" / "v2" / "MORED-v2.0-core.zip"
BASE = "MORED-v2.0-core/WPILGT/Premises {}/{}.csv"
MAISONS = [1, 2, 5, 6, 7, 8, 10]          # logements qui ont un fichier Mains
SEUIL_W = {"Water_heater": 100, "Oven": 100, "Panini_grill": 100, "Hair_dryer": 100, "Blender": 50,
           "Hair_straightner": 25, "Refrigerator": 40, "Freezer": 30, "Washing_machine": 20,
           "Dish_washer": 20, "TV": 20, "TV_monitor": 10, "Laptop_ASUS": 15, "Laptop_MSI": 15}


def lire(z, maison, nom):
    with z.open(BASE.format(maison, nom)) as f:
        d = pd.read_csv(f, usecols=["timestamp", "real_power", "quality_flag"])
    d["timestamp"] = pd.to_datetime(d.timestamp)
    return d[(d.quality_flag == 0) & d.real_power.notna() & (d.real_power >= 0)].set_index("timestamp").real_power


def variables(mains):
    """Une ligne par minute ; uniquement la consommation totale, presente et passee."""
    g = mains.resample("1min")
    x = g.agg(["mean", "min", "max", "std", "count"])
    x["saut_max"] = mains.diff().abs().resample("1min").max()
    x = x[x["count"] >= 6].drop(columns="count")
    for n in (5, 30):
        r = x["mean"].rolling(f"{n}min", min_periods=1)
        x[f"moy_{n}"], x[f"min_{n}"], x[f"max_{n}"] = r.mean(), r.min(), r.max()
    x["diff_1"] = x["mean"].diff()
    x["ecart_min30"] = x["mean"] - x["min_30"]
    return x


def main():
    z = zipfile.ZipFile(ARCHIVE)
    noms = z.namelist()
    lignes = []
    for h in MAISONS:
        X = variables(lire(z, h, "Mains"))
        for nom, seuil in SEUIL_W.items():
            if BASE.format(h, nom) not in noms:
                continue
            p = lire(z, h, nom)
            etat = (p > seuil).astype(float).resample("1min").agg(["mean", "count"])
            y = (etat["mean"] >= 0.5).astype(int)[etat["count"] >= 6]
            d = X.join(y.rename("y"), how="inner")
            n = int(0.7 * len(d))
            tr, te = d.iloc[:n], d.iloc[n:]
            if tr.y.sum() < 100 or te.y.sum() < 100 or tr.y.mean() > 0.95 or te.y.mean() > 0.95:
                lignes.append(dict(maison=h, appareil=nom, minutes_test=len(te), allume_test_pct=100 * te.y.mean(),
                                   note="ecarte : trop peu de minutes allumees (ou eteintes)"))
                continue
            cols = [c for c in d.columns if c != "y"]
            m = HistGradientBoostingClassifier(max_iter=150, learning_rate=0.05, max_depth=4,
                                               min_samples_leaf=50, random_state=42, early_stopping=False)
            pred = m.fit(tr[cols], tr.y).predict(te[cols])
            # regle simple : un seuil sur la puissance totale, choisi sur l'apprentissage
            seuils = np.unique(np.quantile(tr["mean"], np.linspace(0, 0.99, 100)))
            s = max(seuils, key=lambda v: f1_score(tr.y, (tr["mean"] > v).astype(int), zero_division=0))
            regle = f1_score(te.y, (te["mean"] > s).astype(int), zero_division=0)
            toujours = f1_score(te.y, np.ones(len(te)), zero_division=0)
            lignes.append(dict(maison=h, appareil=nom, minutes_test=len(te), allume_test_pct=100 * te.y.mean(),
                               F1_modele=f1_score(te.y, pred, zero_division=0), F1_regle=regle,
                               F1_toujours=toujours, note=""))
    r = pd.DataFrame(lignes)
    r.round(3).to_csv(Path(__file__).with_name("resultats_appareils_v2.csv"), index=False)
    pd.set_option("display.width", 200)
    ok = r[r.note == ""].copy()
    ok["reference"] = ok[["F1_regle", "F1_toujours"]].max(axis=1)
    print(ok.drop(columns="note").sort_values("F1_modele", ascending=False).round(2).to_string(index=False))
    print(f"\ntestes : {len(ok)} | ecartes : {len(r) - len(ok)}")
    print(f"F1 moyen modele {ok.F1_modele.mean():.3f} | meilleure reference {ok.reference.mean():.3f}")
    print("bat la meilleure reference de plus de 0,05 :", int((ok.F1_modele > ok.reference + 0.05).sum()), "/", len(ok))
    print("F1 modele >= 0,80 :", int((ok.F1_modele >= 0.8).sum()), "/", len(ok))
    print("moins bon que la reference :", int((ok.F1_modele < ok.reference).sum()), "/", len(ok))


if __name__ == "__main__":
    main()
