"""Silver -> Gold : table horaire par appareil, cube Spark SQL, variables de prevision.

Usage (dans le conteneur) : gold.py <run_id>
"""
import sys

import numpy as np
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

# Seuil "allume" calcule pour chaque appareil de chaque logement (methode d'Otsu sur log(puissance)).
# Si les niveaux repos et marche sont a moins de ECART_MIN_W l'un de l'autre : non determinable.
# Aucune verite terrain : le seuil est coherent avec les mesures, pas prouve exact.
ECART_MIN_W = 10
# Regle physique : ces appareils ne sont pas "en marche" sous 100 W (veille, bruit). Ajoutee apres examen
# des premiers resultats : a presenter comme un choix de l'equipe.
FORTE_PUISSANCE = ("water_heater", "oven", "panini_grill", "hair_dryer", "washing_machine",
                   "washingmachine", "dish_washer")
MARCHE_MIN_W = 100


def seuil_otsu(valeurs, effectifs):
    """valeurs = puissances en W (triees), effectifs = nombre de mesures. -> (seuil, niveau_repos, niveau_marche)"""
    x, n = np.log1p(valeurs), effectifs.astype(float)
    n_bas = np.cumsum(n)[:-1]
    n_haut = n.sum() - n_bas
    somme = np.cumsum(n * x)[:-1]
    if len(n_bas) == 0:
        return None, float(valeurs[0]), float(valeurs[0])
    moy_bas, moy_haut = somme / n_bas, ((n * x).sum() - somme) / n_haut
    i = int(np.argmax(n_bas * n_haut * (moy_haut - moy_bas) ** 2))   # variance entre les deux groupes

    def mediane(v, e):
        return float(v[np.searchsorted(np.cumsum(e), e.sum() / 2)])

    repos = mediane(valeurs[:i + 1], effectifs[:i + 1])
    marche = mediane(valeurs[i + 1:], effectifs[i + 1:])
    seuil = (valeurs[i] + valeurs[i + 1]) / 2 if marche - repos >= ECART_MIN_W else None
    return (None if seuil is None else float(seuil)), repos, marche


run_id = sys.argv[1]
spark = SparkSession.builder.appName("gold-v2").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
base = f"/lake/gold/mored_v2/{run_id}"
silver = spark.read.format("delta").load(f"/lake/silver/mored_v2/{run_id}")
cle = ["composant", "logement", "appareil"]

# pas d'echantillonnage de chaque appareil (mediane des ecarts), pour la completude et l'energie
ecart = F.unix_timestamp("ts") - F.unix_timestamp(F.lag("ts").over(Window.partitionBy(*cle).orderBy("ts")))
pas = silver.withColumn("ecart", ecart).groupBy(*cle).agg(F.percentile_approx("ecart", 0.5).alias("pas_s"))

# histogramme au watt pres par appareil (petit : on peut le rassembler), puis seuil d'Otsu
histo = (silver.filter(F.col("appareil") != "mains")
         .groupBy(*cle, F.round("puissance_w").alias("w")).count().toPandas())
lignes = []
for (composant, logement, appareil), g in histo.groupby(cle):
    g = g.sort_values("w")
    s, repos, marche = seuil_otsu(g.w.to_numpy(float), g["count"].to_numpy())
    if appareil in FORTE_PUISSANCE and (s is None or s < MARCHE_MIN_W):
        s = float(MARCHE_MIN_W) if g.w.max() >= MARCHE_MIN_W else None
    lignes.append((composant, int(logement), appareil, s, repos, marche))
schema = "composant string, logement int, appareil string, seuil_w double, niveau_repos_w double, niveau_marche_w double"
spark.createDataFrame(lignes, schema).write.format("delta").mode("overwrite").save(f"{base}/seuils")
seuils = spark.read.format("delta").load(f"{base}/seuils")
for r in seuils.orderBy("appareil").collect():
    texte = "non determinable" if r.seuil_w is None else f"{r.seuil_w:.1f} W"
    print(f"RESULTAT seuil {r.appareil}: {texte} (repos {r.niveau_repos_w:.0f} W, marche {r.niveau_marche_w:.0f} W)")

horaire = (silver.join(F.broadcast(pas), cle)
           .join(F.broadcast(seuils.select(*cle, "seuil_w")), cle, "left")
           .withColumn("heure", F.date_trunc("hour", "ts"))
           .groupBy(*cle, "heure", "pas_s", "seuil_w")
           .agg(F.count("*").alias("nb_mesures"),
                F.avg("puissance_w").alias("puissance_moy_w"),
                F.min("puissance_w").alias("puissance_min_w"),
                F.max("puissance_w").alias("puissance_max_w"),
                F.avg("tension_v").alias("tension_moy_v"),
                F.sum("puissance_w").alias("somme_w"),
                F.sum(F.when(F.col("puissance_w") > F.col("seuil_w"), 1).otherwise(0)).alias("nb_allume"))
           # energie sur le temps reellement mesure (watts supposes)
           .withColumn("energie_kwh", F.col("somme_w") * F.col("pas_s") / 3_600_000)
           .withColumn("completude_pct", F.least(F.lit(100.0), 100 * F.col("nb_mesures") * F.col("pas_s") / 3600))
           .withColumn("minutes_allume",
                       F.when(F.col("seuil_w").isNotNull(), F.col("nb_allume") * F.col("pas_s") / 60))
           .drop("somme_w", "nb_allume"))
horaire.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{base}/horaire")
h = spark.read.format("delta").load(f"{base}/horaire")

# ---------- cube analytique en Spark SQL ----------
h.withColumn("jour", F.to_date("heure")).withColumn("heure_du_jour", F.hour("heure")).createOrReplaceTempView("h")
spark.sql("""
    SELECT composant, logement, appareil, jour, heure_du_jour,
           -- niveau : bits (appareil, jour, heure) = 4, 2, 1 ; un bit a 1 = dimension agregee
           grouping_id() AS niveau,
           SUM(energie_kwh) AS energie_kwh,
           SUM(puissance_moy_w * nb_mesures) / SUM(nb_mesures) AS puissance_moy_w,
           MAX(puissance_max_w) AS puissance_max_w,
           SUM(minutes_allume) AS minutes_allume,
           SUM(nb_mesures) AS nb_mesures
    FROM h
    GROUP BY composant, logement, CUBE(appareil, jour, heure_du_jour)
""").write.format("delta").mode("overwrite").save(f"{base}/cube")
spark.read.format("delta").load(f"{base}/cube").createOrReplaceTempView("cube")

# ---------- variables de prevision : consommation totale (mains), heure suivante ----------
# seules les heures presque completes comptent ; les decalages se font sur l'horodatage, pas sur le rang
totaux = (h.filter((F.col("appareil") == "mains") & (F.col("completude_pct") >= 90))
          .select("composant", "logement", "heure", F.col("puissance_moy_w").alias("y")))


def decale(n, nom):
    """Valeur de l'heure t+n, ramenee sur la ligne t."""
    return totaux.select("composant", "logement", (F.col("heure") - F.expr(f"INTERVAL {n} HOUR")).alias("heure"),
                         F.col("y").alias(nom))


prevision = totaux.withColumnRenamed("y", "puissance_h")
for n, nom in [(-1, "puissance_h_moins_1"), (-2, "puissance_h_moins_2"), (-24, "puissance_h_moins_24"),
               (1, "cible_puissance_h_plus_1")]:
    prevision = prevision.join(decale(n, nom), ["composant", "logement", "heure"], "left")
(prevision.withColumn("heure_du_jour", F.hour("heure")).withColumn("jour_semaine", F.dayofweek("heure"))
 .write.format("delta").mode("overwrite").save(f"{base}/prevision"))

# ---------- controles ----------
n_silver = silver.count()
n_horaire = h.agg(F.sum("nb_mesures")).first()[0]
n_cube = spark.sql("SELECT SUM(nb_mesures) AS n FROM cube WHERE niveau = 7").first().n
p = spark.read.format("delta").load(f"{base}/prevision")
print(f"RESULTAT mesures silver={n_silver} horaire={n_horaire} cube_total={n_cube} "
      f"coherent={n_silver == n_horaire == n_cube}")
print(f"RESULTAT lignes horaire={h.count()} cube={spark.table('cube').count()} prevision={p.count()} "
      f"prevision_completes={p.dropna(subset=['puissance_h_moins_1', 'cible_puissance_h_plus_1']).count()}")
print("RESULTAT energie et usage par appareil (requete sur le cube) :")
for r in spark.sql("""
    SELECT appareil, ROUND(energie_kwh, 1) AS kwh, ROUND(puissance_moy_w, 0) AS w_moy,
           ROUND(puissance_max_w, 0) AS w_max, ROUND(minutes_allume / 60, 0) AS h_allume
    FROM cube WHERE niveau = 3 ORDER BY kwh DESC""").collect():
    print(f"RESULTAT   {r.appareil}: {r.kwh} kWh | moyenne {r.w_moy} W | max {r.w_max} W | allume {r.h_allume} h")
spark.stop()
sys.exit(0 if n_silver == n_horaire == n_cube else 1)
