# Suivi opérationnel Kafka

Depuis la racine du projet, lancer Docker Desktop puis exécuter

```powershell
docker compose -f plateforme/docker-compose.yml -f plateforme/observabilite/compose.yml --profile bronze --profile suivi up -d kafka kafka-exporter prometheus grafana
```

Grafana est accessible sur http://localhost:3000 et Prometheus sur http://localhost:9090.
Le tableau **MORED — Suivi Kafka** est provisionné automatiquement dans Grafana.

Les panneaux présentent les offsets cumulés, leur variation par seconde sur cinq minutes, le retard des groupes ayant des offsets validés et les échecs de collecte Prometheus. Le panneau de retard peut rester vide avec Spark Structured Streaming, qui conserve ses offsets dans ses checkpoints. Les échecs de collecte décrivent la disponibilité de l’exporteur. Les offsets servent d’approximation du nombre de messages et la vitesse sera nulle après la fin de l’ingestion.

Pour observer une nouvelle ingestion, lancer `py plateforme/ingerer_bronze_v2.py --logement 1` avec les données MORED présentes. La collecte est effectuée toutes les 15 secondes.

Pour arrêter les trois services de suivi

```powershell
docker compose -f plateforme/docker-compose.yml -f plateforme/observabilite/compose.yml --profile suivi stop kafka-exporter prometheus grafana
```
