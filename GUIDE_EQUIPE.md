# Guide de l'équipe : comprendre le projet, le lancer, faire sa tâche

À lire en entier avant de commencer. La chaîne a été testée **sur le PC d'Ali seulement** (Windows 11, 15,6 Go de RAM).

## 1. Le projet en 5 lignes

Un fournisseur d'énergie (cas supposé) veut suivre la consommation de logements marocains, **prévoir l'heure suivante** et savoir **quels appareils fonctionnent**. Nous utilisons les mesures réelles **MORED v2.0** : date, tension, puissance, pour la maison entière et pour certains appareils. Les anciennes mesures sont **rejouées** pour imiter le temps réel.

## 2. Le trajet des données

```
Fichiers MORED -> Kafka Connect -> Kafka -> Spark -> Bronze -> Silver -> Gold -> Modèle -> Power BI
                                                     (brut)   (propre)  (prêt)
```

| Mot | En simple |
| --- | --- |
| Kafka | Une boîte aux lettres qui garde les messages. Un **topic** est une boîte |
| Kafka Connect | L'outil qui remplit Kafka à partir de fichiers ou d'une base |
| Spark | Le moteur qui traite les données |
| Delta Lake | Le format des tables (Bronze, Silver, Gold) |
| Bronze | Les lignes telles que reçues, avec leur source et l'heure d'arrivée |
| Silver | Les lignes typées et contrôlées ; les mauvaises vont en **quarantaine** avec leur motif |
| Gold | Les tables utiles : par heure, cube, variables du modèle |
| Kappa | Un seul chemin en flux ; pour recalculer, on rejoue Kafka |
| run_id | Le numéro d'un passage, par exemple `20261213_220632` |

## 3. Ce qui marche et ce qui reste

| Partie | État |
| --- | --- |
| Bronze, Silver, Gold, modèle Spark MLlib, export CSV | Fait pour **un logement** (WPILGT 1) |
| CDC, Airflow, MLflow | Fait (Yassine), à vérifier sur chaque PC : voir partie 6 |
| Power BI, Grafana | À faire (Imad) |
| Autres logements, gouvernance, RGPD, rejeu après panne, rapport, soutenance | À faire ensemble |

## 4. Installer (une seule fois)

Il faut : **Docker Desktop**, **Git**, **Python 3** (commande `py`), Internet, et de préférence 16 Go de RAM. Prévoir environ 20 Go de disque libre (estimation).

Ouvrir Docker Desktop, attendre « Engine running », puis dans PowerShell :

```powershell
git clone https://github.com/aliait12/mored-bigdata-electricite-maroc.git
```

```powershell
Set-Location mored-bigdata-electricite-maroc
```

Télécharger les données (310 Mo) et vérifier qu'elles sont intactes :

```powershell
curl.exe -L --fail --create-dirs -o data\mored\v2\MORED-v2.0-core.zip "https://zenodo.org/records/25136506/files/MORED-v2.0-core.zip?download=1"
```

```powershell
(Get-FileHash data\mored\v2\MORED-v2.0-core.zip -Algorithm MD5).Hash
```

Résultat attendu : `A1DFF1726921C60E784078321B1A149F`.

Télécharger les images Docker **avant** de lancer (plusieurs Go, peut être long) :

```powershell
docker pull apache/kafka:4.0.0
```

```powershell
docker pull quay.io/jupyter/pyspark-notebook:spark-4.0.0
```

## 5. Lancer la chaîne

Fermer les applications lourdes. Toujours depuis le dossier du projet.

**a. Bronze** (le premier passage télécharge aussi des bibliothèques) :

```powershell
py plateforme\ingerer_bronze_v2.py --logement 1
```

Réussi si la fin affiche `TEST REUSSI (run ...)`. **Noter le run_id**, puis le mettre dans une variable (remplacer par le vôtre) :

```powershell
$run = "20261213_220632"
```

**b. Silver** (le premier passage construit l'image avec Great Expectations) :

```powershell
docker compose -f plateforme\docker-compose.yml --profile silver run --rm --build -T silver /work/spark/silver.py $run
```

**c. Gold :**

```powershell
docker compose -f plateforme\docker-compose.yml --profile silver run --rm -T silver /work/spark/gold.py $run
```

**d. Modèle :**

```powershell
docker compose -f plateforme\docker-compose.yml --profile silver run --rm -T silver /work/spark/ml_gold.py $run
```

**e. Fichiers pour Power BI** (créés dans `data\powerbi`) :

```powershell
docker compose -f plateforme\docker-compose.yml --profile silver run --rm -T silver /work/spark/export_powerbi.py $run
```

**f. Arrêter :**

```powershell
docker compose -f plateforme\docker-compose.yml --profile bronze --profile cdc --profile silver --profile airflow --profile mlflow stop
```

Les étapes b à e peuvent aussi être lancées d'un clic depuis Airflow, et le modèle peut être suivi dans MLflow : voir la partie 6 (Yassine).

Dans les messages, lire les lignes qui commencent par `RESULTAT`. Le reste est technique.

| Problème | Que faire |
| --- | --- |
| `failed to connect to the docker API` | Ouvrir Docker Desktop et attendre « Engine running » |
| Très lent ou bloqué | Fermer les applications, redémarrer Docker Desktop, relancer |
| Une autre erreur | Copier les 20 dernières lignes et les envoyer au groupe |

## 6. La tâche de chacun

### Ali : ingestion, qualité, modèle
Expliquer Bronze, Silver, Gold et le modèle. Fichiers : `plateforme/spark/`. Ensuite : passer d'autres logements (`--logement 2`).

### Yassine : CDC, Airflow, MLflow

**Tâche 1 : CDC.** Quand un client change dans PostgreSQL, le changement doit arriver dans Kafka puis dans Bronze.
1. Ajouter un service PostgreSQL dans `plateforme/docker-compose.yml`, avec une table de clients **fictifs**.
2. Ajouter Debezium (un connecteur Kafka Connect pour PostgreSQL).
3. Écrire un traitement Spark qui copie ce topic dans Bronze.
Réussi si : un `INSERT`, un `UPDATE` et un `DELETE` apparaissent dans Bronze.

**Tâche 2 : Airflow.** Un DAG qui enchaîne Silver, Gold, modèle, export.
Réussi si : un clic lance les étapes dans l'ordre et une erreur arrête la suite.

**Tâche 3 : MLflow.** Enregistrer les réglages, la MAE et la RMSE de `ml_gold.py`.
Réussi si : deux essais sont comparables dans l'interface.

#### Ce qui a été fait et comment le vérifier

**CDC.** Fichiers : `plateforme/cdc/` (table de clients fictifs, connecteur Debezium), `plateforme/spark/bronze_cdc.py`, `plateforme/tester_cdc.py`.
PostgreSQL 17 (réplication logique) → Debezium 3.8 dans Kafka Connect → topic `cdc.public.clients` → Spark → Delta `/lake/bronze/cdc/clients`.
Le mot de passe de la base est créé au premier lancement dans `plateforme\.env` (ignoré par Git).
Test complet (fait un `INSERT`, un `UPDATE` et un `DELETE`, puis vérifie Bronze) :

```powershell
py plateforme\tester_cdc.py
```

Réussi si la fin affiche `INSERT=True UPDATE=True DELETE=True` puis `TEST CDC REUSSI`.
Pour faire un changement à la main puis le copier dans Bronze :

```powershell
docker compose -f plateforme\docker-compose.yml --profile cdc exec postgres psql -U mored -d clients -c "UPDATE clients SET ville = 'Agadir' WHERE id = 1"
```

```powershell
docker compose -f plateforme\docker-compose.yml --profile cdc run --rm -T spark /work/spark/bronze_cdc.py
```

```powershell
docker compose -f plateforme\docker-compose.yml --profile cdc run --rm -T spark /work/spark/verifier_cdc.py
```

**Airflow.** Fichier : `plateforme/airflow/dags/mored_chaine.py`. Le DAG `mored_chaine` enchaîne `silver` → `gold` → `modele` → `export_powerbi`. La première fois, la construction de l'image prend plusieurs minutes.

```powershell
docker compose -f plateforme\docker-compose.yml --profile silver --profile airflow up -d --build mlflow airflow
```

Ouvrir <http://localhost:8080> (pas de mot de passe : l'interface n'est ouverte que sur ce PC), cliquer sur `mored_chaine`, puis sur **Trigger** et saisir le run_id Bronze. Les quatre étapes passent au vert l'une après l'autre.
Vérifier l'arrêt sur erreur : relancer avec un run_id qui n'existe pas, par exemple `20000101_000000`. `silver` passe en rouge (`failed`) et les trois autres en orange (`upstream_failed`) : elles ne sont pas lancées.

**MLflow.** `ml_gold.py` enregistre les réglages (profondeur, arbres, pas d'apprentissage...), la MAE, la RMSE et celles de la prévision naïve dans l'expérience `mored_prevision_heure_suivante`. Si MLflow n'est pas démarré, le modèle tourne quand même et l'affiche.
MLflow démarre avec Airflow (chaque passage du DAG fait un essai) ou seul :

```powershell
docker compose -f plateforme\docker-compose.yml --profile mlflow up -d --build
```

Deux essais avec des réglages différents :

```powershell
docker compose -f plateforme\docker-compose.yml --profile silver run --rm --build -T silver /work/spark/ml_gold.py $run
```

```powershell
docker compose -f plateforme\docker-compose.yml --profile silver run --rm -T silver /work/spark/ml_gold.py $run --pas 0.1
```

Ouvrir <http://localhost:5000>, expérience `mored_prevision_heure_suivante`, cocher les deux essais puis **Compare** : réglages et MAE / RMSE côte à côte.
Options de `ml_gold.py` : `--pas` (0,05 par défaut), `--profondeurs 2,3`, `--arbres 50,100`.
Chaque essai remplace les prédictions et le modèle enregistrés pour ce run_id : relancer sans option à la fin pour revenir au réglage habituel avant l'export Power BI.

### Imad : Power BI et Grafana

**Tâche 1 : Power BI** (Power BI Desktop). Il faut les fichiers de `data\powerbi` : les produire avec la partie 5, ou les demander à Ali.
Importer avec *Obtenir les données > Texte/CSV* (séparateur `;`, virgule décimale).

| Fichier | Contenu | Graphiques possibles |
| --- | --- | --- |
| `horaire.csv` | Par appareil et par heure | Consommation dans le temps, énergie par appareil |
| `cube.csv` | Totaux à plusieurs niveaux, colonne `niveau` | Totaux par appareil (`niveau` = 3) |
| `prevision.csv` | Consommation totale et valeurs passées | Courbe de consommation |
| `predictions.csv` | Valeur réelle et prévue (3 jours de test) | Réel contre prévu |

Attention : ne pas additionner des lignes de `cube.csv` de niveaux différents. `mains` est le total du logement : ne pas l'ajouter aux appareils.
Réussi si : une page avec 4 KPI et 4 à 6 graphiques lisibles.

**Tâche 2 : Grafana** avec Prometheus : messages Kafka reçus, retard, erreurs.

## 7. Travailler avec Git

Chacun travaille **sur sa branche** et envoie **son propre travail** avec **son compte** : le professeur voit les contributions.

```powershell
git checkout -b prenom-tache
```

```powershell
git add .
```

```powershell
git status
```

```powershell
git commit -m "Ce que j'ai fait"
```

```powershell
git push -u origin prenom-tache
```

Puis ouvrir une **Pull request** sur GitHub. Ne jamais ajouter de données ni de mot de passe.
Avant de commencer une nouvelle tâche : `git checkout main` puis `git pull`.

## 8. Expliquer le projet au professeur

« Nous construisons une plateforme qui suit la consommation électrique de logements marocains. Kafka Connect envoie les mesures dans Kafka, Spark les enregistre en trois couches Bronze, Silver et Gold, puis un modèle Spark MLlib prévoit la consommation de l'heure suivante. »

Chiffres actuels (un logement) : 3 023 355 lignes en Bronze, 3 023 306 en Silver, 49 en quarantaine. Modèle : erreur moyenne de 29,5 W contre 40,7 W pour la meilleure référence simple, sur 79 heures de test.

Limites à dire : un seul logement testé, temps réel simulé, fuseau horaire non confirmé.

**Chacun doit pouvoir expliquer sa partie et le trajet complet.** Vérifier les règles du cours sur l'aide d'une IA et la mentionner si nécessaire.
