"""MORED enrichi : une ligne par logement et par heure (prototype pandas de la future table Gold).

    python scripts/enrichir_mored.py      ->  data/gold/mored_horaire.csv

Les fichiers d'origine ne sont pas modifies. Les colonnes calculees n'ajoutent pas de nouvelles mesures.
"""
import json
from pathlib import Path

import numpy as np
import pandas as pd

RACINE = Path(__file__).resolve().parents[1]
WP = RACINE / "data" / "mored" / "wp"
METEO = RACINE / "data" / "meteo" / "sale_2020.json"
SORTIE = RACINE / "data" / "gold" / "mored_horaire.csv"

LOGEMENTS = [1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12]   # APT10 = copie contenue dans APT12
PAS = {h: 10 if h <= 5 else 5 for h in LOGEMENTS}
SALE = [1, 2, 3, 4, 5, 6]                          # deduit du README (durees et moyennes concordantes)
# dates du Ramadan au Maroc, saisies de memoire : A VERIFIER avec une source officielle
RAMADAN = [("2020-04-25", "2020-05-23"), ("2021-04-14", "2021-05-12")]


def horaire(home):
    d = pd.read_csv(WP / f"APT{home}.csv")
    d["timestamp"] = pd.to_datetime(d.timestamp, format="%d/%m/%Y %H:%M:%S")
    d["doublon"] = d.timestamp.duplicated()
    heure = d.timestamp.dt.floor("h")
    qualite = pd.DataFrame({
        "nb_doublons": d.doublon,
        "nb_puissance_absente": d.real_power.isna() & ~d.doublon,
        "nb_puissance_negative": (d.real_power < 0) & ~d.doublon,
        "nb_tension_suspecte": ((d.Vrms < 200) | (d.Vrms > 260)) & ~d.doublon,
    }).groupby(heure).sum()

    u = d[~d.doublon]
    # meme regle de nettoyage que les essais ML
    u = u[~(u.real_power.isna() | (u.real_power < 0) | (u.Vrms == 0) | (u.Vrms > 260))].sort_values("timestamp")
    ecart = u.timestamp.diff().dt.total_seconds()
    saut = (u.real_power.diff().abs() > 200) & (ecart <= PAS[home])   # variation brusque entre 2 mesures voisines
    h = u.timestamp.dt.floor("h")
    g = u.groupby(h)
    t = g.agg(nb_mesures=("real_power", "size"),
              puissance_moy=("real_power", "mean"), puissance_mediane=("real_power", "median"),
              puissance_min=("real_power", "min"), puissance_max=("real_power", "max"),
              puissance_ecart_type=("real_power", "std"),
              tension_moy=("Vrms", "mean"), tension_min=("Vrms", "min"),
              tension_max=("Vrms", "max"), tension_ecart_type=("Vrms", "std"))
    t["puissance_p95"] = g.real_power.quantile(0.95)
    t["nb_sauts_puissance"] = saut.groupby(h).sum()

    # grille horaire continue : les heures sans mesure restent presentes (vides), pour des decalages exacts
    grille = pd.date_range(heure.min(), heure.max(), freq="h")
    t = t.reindex(grille)
    t = t.join(qualite)
    t[["nb_mesures"] + list(qualite.columns)] = t[["nb_mesures"] + list(qualite.columns)].fillna(0).astype(int)
    t["completude_pct"] = 100 * t.nb_mesures / (3600 / PAS[home])
    t["heure_valide"] = t.completude_pct >= 90

    t["amplitude_puissance"] = t.puissance_max - t.puissance_min
    t["facteur_charge"] = t.puissance_moy / t.puissance_max.where(t.puissance_max > 0)
    t["energie_kwh_estimee"] = (t.puissance_moy / 1000).where(t.heure_valide)   # suppose des watts

    # historique : uniquement le passe et l'heure courante, a partir des heures valides
    y = t.puissance_moy.where(t.heure_valide)
    for n in (1, 2, 24, 168):
        t[f"puissance_h_moins_{n}"] = y.shift(n)
    t["moyenne_3h"] = y.rolling(3, min_periods=2).mean()
    t["moyenne_24h"] = y.rolling(24, min_periods=18).mean()
    t["ecart_type_24h"] = y.rolling(24, min_periods=18).std()
    t["maximum_24h"] = y.rolling(24, min_periods=18).max()
    t["variation_1h"] = y - y.shift(1)
    t["ecart_a_moyenne_24h"] = y - t.moyenne_24h
    t["cible_puissance_h_plus_1"] = y.shift(-1)       # ce qu'on veut prevoir : JAMAIS une variable d'entree

    t["annee"] = t.index.year
    t["mois"] = t.index.month
    t["jour_semaine"] = t.index.dayofweek + 1         # 1 = lundi
    t["heure_du_jour"] = t.index.hour
    t["week_end"] = t.index.dayofweek >= 5
    t["periode_journee"] = pd.cut(t.index.hour, [-1, 5, 11, 17, 23],
                                  labels=["nuit", "matin", "apres-midi", "soir"]).astype(str)
    jour = t.index.normalize()
    t["ramadan"] = np.logical_or.reduce([(jour >= a) & (jour <= b) for a, b in RAMADAN])

    t.insert(0, "heure", t.index)
    t.insert(0, "logement_id", f"APT{home}")
    t["eligible_ml"] = home != 7
    t["ville"] = "Sale" if home in SALE else ("Tetouan" if home == 7 else None)
    return t.reset_index(drop=True)


def ajouter_meteo(t):
    """Salé uniquement. Horodatage MORED suppose en GMT+1 : la fin de l'heure locale t vaut t:00 UTC."""
    noms = ["meteo_temperature_c", "meteo_humidite_pct", "meteo_vent_kmh", "meteo_rayonnement_wm2"]
    m = json.loads(METEO.read_text(encoding="utf-8"))["hourly"]
    w = pd.DataFrame({"heure": pd.to_datetime(m["time"]), noms[0]: m["temperature_2m"],
                      noms[1]: m["relative_humidity_2m"], noms[2]: m["wind_speed_10m"],
                      noms[3]: m["shortwave_radiation"]})
    out = t.merge(w, on="heure", how="left", validate="many_to_one")
    out.loc[~out.logement_id.isin([f"APT{h}" for h in SALE]), noms] = np.nan
    return out


def main():
    table = ajouter_meteo(pd.concat([horaire(h) for h in LOGEMENTS], ignore_index=True))
    SORTIE.parent.mkdir(parents=True, exist_ok=True)
    table.to_csv(SORTIE, index=False, float_format="%.4f", date_format="%Y-%m-%d %H:%M:%S")
    print(f"{len(table)} lignes, {table.shape[1]} colonnes -> {SORTIE}")


if __name__ == "__main__":
    main()
