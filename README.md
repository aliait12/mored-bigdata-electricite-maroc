# Suivi et prévision de la consommation électrique par appareil dans des logements marocains

Projet « Processus Décisionnel Big Data » : plateforme décisionnelle de bout en bout (architecture Kappa, médaillon Bronze / Silver / Gold) sur les données **MORED v2.0**.

**Sujet validé par l'enseignant.**

**Pour installer, lancer et connaître sa tâche : lire [GUIDE_EQUIPE.md](GUIDE_EQUIPE.md).**

## Équipe

| Membre | Rôle |
| --- | --- |
| AIT OUIAZZANE Ali | Ingestion (Bronze), Silver, Gold, Git, Machine Learning Spark MLlib |
| MAHFOUD Yassine | CDC (Debezium), orchestration Airflow, suivi MLflow |
| AGHFIR Imad | Dashboards et suivi Grafana |

Gouvernance, RGPD, rapport et soutenance : travail commun, responsabilités à préciser.

## Questions métier

1. Quelle sera la consommation d'un logement dans l'heure suivante ?
2. D'après la consommation totale, quels appareils sont allumés ?

## Architecture prévue

MORED → Kafka Connect ou NiFi → Kafka → Spark Structured Streaming → Delta Lake (Bronze → Silver → Gold) → Spark SQL et MLlib → dashboards.

CDC : table PostgreSQL de clients **fictifs** suivie par Debezium.
Orchestration et MLOps : Airflow, MLflow. Restitution : Power BI (dashboard métier, à la place de Superset), Grafana (suivi temps réel).
Gouvernance : OpenMetadata, sécurité et RGPD. Le temps réel est un **rejeu** de mesures historiques.

## État d'avancement

| Étape | État |
| --- | --- |
| Validation du sujet | Fait |
| Contrôle de qualité de MORED v2.0 | Fait |
| Lecture de MORED v2.0 avec Spark et table horaire (essai) | Réussi |
| Essais de Machine Learning hors plateforme | Fait |
| Kafka → Spark → Delta Bronze avec les anciens fichiers WP (1 000 lignes) | Réussi |
| Kafka Connect → Kafka → Spark → Delta Bronze, MORED v2.0, logement WPILGT 1 (3 023 355 lignes) | Réussi |
| Bronze : reste de MORED v2.0 | À faire |
| CDC avec Debezium (INSERT, UPDATE, DELETE jusqu'à Bronze) | Fait, à confirmer sur un PC de l'équipe |
| Silver et Great Expectations, logement WPILGT 1 (3 023 306 lignes, 49 en quarantaine) | Réussi |
| Silver : reste de MORED v2.0 | À faire |
| Gold : table horaire, cube Spark SQL, variables de prévision, logement WPILGT 1 | Réussi |
| Gold : reste de MORED v2.0 | À faire |
| Modèle Spark MLlib sur Gold, logement WPILGT 1 (premier essai) | Réussi |
| Airflow (DAG Silver → Gold → modèle → export), MLflow (suivi des essais) | Fait, à confirmer sur un PC de l'équipe |
| Dashboards | À faire |
| Catalogue, sécurité, RGPD | À faire |
| Tests Kappa : rejeu depuis Kafka et reprise après panne de Bronze, logement WPILGT 1 | Réussi |
| Test de charge | À faire |

## Données

**MORED v2.0**, licence CC BY 4.0 : <https://zenodo.org/records/25136506> (DOI 10.5281/zenodo.25136506).
Article à citer : Ahajjam, M.A. et al., *MORED: A Moroccan Buildings' Electricity Consumption Dataset*, Energies 2020, 13, 6737, doi:10.3390/en13246737.
Les données ne sont pas versionnées. Téléchargement depuis la racine du projet (309,6 Mo) :

```powershell
curl.exe -L --fail --create-dirs -o data\mored\v2\MORED-v2.0-core.zip "https://zenodo.org/records/25136506/files/MORED-v2.0-core.zip?download=1"
```

```powershell
(Get-FileHash data\mored\v2\MORED-v2.0-core.zip -Algorithm MD5).Hash
```

Résultat attendu : `A1DFF1726921C60E784078321B1A149F`.

| Partie | Contenu |
| --- | --- |
| WP (consommation totale) | 10 fichiers, 8 553 460 mesures |
| WPILGT (par appareil) | 44 fichiers, 36 224 792 mesures : 7 totaux et 37 appareils |
| Événements | 9 fichiers, 5 219 784 lignes |

Colonnes des mesures : `timestamp`, `Vrms`, `real_power`, `quality_flag`. Le logement et l'appareil viennent des noms de dossiers et de fichiers.

Limites à respecter :

- les numéros de logement de WP et de WPILGT ne doivent pas être joints ;
- fuseau horaire et passage à l'heure d'été non confirmés ;
- étiquettes d'événements non vérifiées de façon indépendante ;
- nombre de foyers distincts non établi ; ne pas tenter d'identifier les participants.

## Résultats des essais

**Spark (mode local, conteneur limité à 3 Gio)** : 44 778 252 lignes lues, 68 202 lignes horaires, 93 secondes, pic de 1,54 Gio. Sans Kafka ni Delta. Trace : `ml/journal_spark_v2.txt`.

**Appareil allumé ou non** (`ml/test_appareils_v2.py`, scikit-learn) : 22 cas testés, F1 d'au moins 0,80 sur 7, F1 moyen 0,58 contre 0,53 pour la meilleure référence, moins bon que la référence sur 10. Même logement pour l'apprentissage et le test.

**Prévision à une heure** (anciens fichiers WP d'origine, `GBTRegressor` Spark, 2 107 heures, 10 logements) : MAE 72,7 contre 86,9 pour la prévision naïve (-16,4 %). Le test avait été consulté avant l'amélioration : ce score n'est pas totalement indépendant.

La météo et des variables supplémentaires ont été essayées puis écartées (`ml/validation_meteo.csv`, `ml/validation_colonnes.csv`).

## Structure

```
scripts/      récupération et préparation des anciens fichiers WP
ml/           essais de Machine Learning et résultats
plateforme/   Docker Compose, traitements Spark, CDC (cdc/), Airflow (airflow/), MLflow (mlflow/)
data/         données locales (non versionnées)
```

## Versions

| Composant | Version |
| --- | --- |
| Docker / Compose | 29.7.2 / 5.4.0 |
| Python (Windows) | 3.13 |
| Spark (`quay.io/jupyter/pyspark-notebook:spark-4.0.0`) | 4.0.0 |
| Kafka (`apache/kafka`) | 4.0.0 |
| Delta Lake (`delta-spark_2.13`) | 4.0.0 |
| Connecteur `spark-sql-kafka-0-10_2.13` | 4.0.0 |
| PostgreSQL (`postgres`) | 17 |
| Debezium PostgreSQL (Maven Central) | 3.8.0.Final |
| Airflow | 3.4.1 |
| MLflow | 3.18.2 |

## Ingestion Bronze (MORED v2.0)

Kafka Connect publie les fichiers d'un logement (un topic par fichier), Spark les écrit tels quels dans Delta Lake, puis un contrôle compare chaque fichier à la table et relance l'écriture pour vérifier l'absence de doublons. Docker Desktop doit être ouvert.

```powershell
py plateforme\ingerer_bronze_v2.py --logement 1
```

Bronze garde la ligne d'en-tête de chaque fichier : Silver devra la retirer.
Le connecteur de fichiers de Kafka convient à ce projet de cours, pas à une production.

## Silver (qualité)

Typage, quarantaine des lignes écartées (avec leur motif) et contrôles Great Expectations 1.25.0. L'argument est l'identifiant affiché par l'ingestion Bronze. La première exécution construit l'image (téléchargement depuis PyPI).

```powershell
docker compose -f plateforme\docker-compose.yml --profile silver run --rm --build -T silver /work/spark/silver.py <run_id>
```

Règles : puissance présente et comprise entre 0 et 5 000 W, `quality_flag` à 0, pas de doublon (appareil, instant). Tension hors de 180-260 V : alerte seulement.

## Gold (cube et variables)

```powershell
docker compose -f plateforme\docker-compose.yml --profile silver run --rm -T silver /work/spark/gold.py <run_id>
```

Trois tables Delta : `horaire` (par appareil et par heure), `cube` (`GROUP BY CUBE(appareil, jour, heure_du_jour)`), `prevision` (consommation totale et valeurs passées, cible à une heure).
Les seuils « allumé » sont des choix de l'équipe. L'énergie suppose des watts et inclut les faibles puissances mesurées quand un appareil ne fonctionne pas.

## Modèle Spark MLlib sur Gold

```powershell
docker compose -f plateforme\docker-compose.yml --profile silver run --rm -T silver /work/spark/ml_gold.py <run_id>
```

`GBTRegressor` : puissance totale de l'heure suivante, découpage chronologique 70 / 15 / 15, réglage choisi sur la validation. Prédictions et modèle enregistrés dans le volume Delta.

Logement WPILGT 1, test de 79 heures (20 au 23 juin 2020), MAE :

| Méthode | MAE (W) | RMSE (W) |
| --- | --- | --- |
| `GBTRegressor` | 29,5 | 48,5 |
| Profil horaire du passé | 40,7 | 52,3 |
| Moyenne des 24 dernières heures | 43,9 | 60,9 |
| Moyenne constante | 44,5 | 60,7 |
| Heure en cours (naïve) | 60,4 | 74,4 |
| Même heure la veille | 61,2 | 75,1 |

Face à la meilleure référence, la MAE baisse d'environ 28 %. Un seul logement et trois jours de test : ce n'est pas un résultat général.

### Logement WPILGT 2 (run 20261213_230140)

Bronze : 4 372 784 lignes. Gold : 4 372 772 mesures, 1 167 heures de prévision.
Modèle : MAE 54,2 W contre 64,0 W pour la prévision naïve sur 171 heures de test (-15 %). Sur les 158 heures comparables à toutes les références : 56,0 W contre 65,0 W pour la meilleure (l'heure en cours), soit environ -14 %.

### Seuil « allumé »

Calculé pour chaque appareil de chaque logement (méthode d'Otsu sur le logarithme de la puissance), table Gold `seuils`. Si les niveaux repos et marche diffèrent de moins de 10 W : non déterminable. Appareils à forte puissance : pas « allumé » sous 100 W (règle ajoutée après examen des premiers résultats). Aucune vérité terrain : ces durées sont des estimations. Non déterminables : mixeur (logement 1), lave-linge (logement 2, jamais au-dessus de 68 W).
L'essai de reconnaissance des appareils (`ml/test_appareils_v2.py`) utilise encore les anciens seuils fixes.

## Tests Kappa (rejeu et reprise)

```powershell
py plateforme\ingerer_bronze_v2.py --logement 1
py plateforme\test_kappa.py --run <run_id affiché par la commande précédente>
```

Le test construit Bronze, Silver et Gold, puis calcule une empreinte de chaque couche. Il supprime ensuite les couches du run et les reconstruit **depuis Kafka seul** : les empreintes sont identiques (rejeu complet : 277 s). Il coupe enfin Bronze en pleine écriture (`docker kill`, environ un tiers des lignes écrites), redémarre Kafka et relance Bronze avec le même checkpoint : les 3 023 355 messages sont conservés, aucune ligne en double, couches identiques à la référence. Durée totale : environ 16 minutes.
Les nombres à virgule sont comparés par leur somme, avec une tolérance de 1e-9 : l'ordre d'addition change les derniers chiffres (environ 1e-13) d'une exécution à l'autre.

## CDC (Debezium)

Table PostgreSQL de clients **fictifs** (`plateforme/cdc/init.sql`), lue par Debezium dans Kafka Connect, topic `cdc.public.clients`, copiée par Spark dans la table Delta `/lake/bronze/cdc/clients` (message brut, plus l'opération `c`, `u`, `d` ou `r` et l'identifiant du client).

```powershell
py plateforme\tester_cdc.py
```

Le test fait un `INSERT`, un `UPDATE` et un `DELETE` puis vérifie que les trois sont dans Bronze. Le mot de passe de la base est créé dans `plateforme\.env`, qui n'est pas versionné.

## Orchestration (Airflow) et suivi des essais (MLflow)

```powershell
docker compose -f plateforme\docker-compose.yml --profile silver --profile airflow up -d --build mlflow airflow
```

Airflow : <http://localhost:8080>, DAG `mored_chaine` (Trigger avec le run_id Bronze). Les étapes Silver, Gold, modèle et export se suivent ; si l'une échoue, les suivantes ne sont pas lancées.
MLflow : <http://localhost:5000>, expérience `mored_prevision_heure_suivante` (réglages, MAE, RMSE, références naïves). Détails et vérifications : [GUIDE_EQUIPE.md](GUIDE_EQUIPE.md), partie 6.

## Test Bronze (anciens fichiers)

Utilise `data/mored/wp/APT1.csv` (`py scripts\telecharger_mored.py`). Docker Desktop doit être ouvert.

```powershell
py plateforme\test_bronze.py
```

```powershell
docker compose -f plateforme\docker-compose.yml --profile bronze stop
```

Le script de rejeu ne sert qu'à ce test : il ne remplace pas l'ingestion NiFi ou Kafka Connect demandée.
Non testés : gros volume dans Kafka, panne pendant l'écriture, rejeu après changement de logique.
