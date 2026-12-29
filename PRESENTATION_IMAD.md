# Soutenance — Imad Aghfir

## Power BI

Notre rapport suit la consommation électrique du logement WPILGT 1 à partir des tables Gold exportées en CSV. La première page présente les indicateurs et la comparaison des prévisions. La deuxième page montre les évolutions quotidiennes de l’énergie et de la tension.

| Indicateur | Résultat du logement 1 |
| --- | --- |
| Énergie totale du logement | Environ 70,9 kWh, affichés arrondis à 71 |
| Puissance moyenne horaire | 135,99 W |
| Pic de puissance | Environ 2 177 W |
| MAE du modèle | 29,54 W sur 79 heures de test |

Le graphique par appareil exclut `mains`, qui représente le total du logement. Le cube contient plusieurs niveaux d’agrégation. La mesure par appareil utilise uniquement le niveau 3 pour éviter le double comptage.

La MAE est la moyenne des écarts absolus entre puissance prévue et puissance réelle. Sur ce test, la référence naïve obtient environ 60,4 W de MAE. Les résultats concernent un logement et quelques jours de test. La généralisation demande d’autres logements et périodes.

## Grafana

Le tableau **MORED — Suivi Kafka** utilise Prometheus et Kafka Exporter. Il présente les offsets cumulés, leur variation par seconde sur cinq minutes, le retard des groupes consommateurs et les échecs de collecte.

Lors de la vérification, le cumul des offsets était de 3 023 355. L’ingestion était terminée, donc le débit pouvait être nul. Le retard était sans données. Spark Structured Streaming conserve ses offsets dans ses checkpoints et les groupes avec offsets validés ne sont pas nécessairement disponibles. Les échecs de collecte indiquent si Prometheus peut interroger l’exporteur. Ils ne couvrent pas toutes les erreurs Kafka.

## Démonstration

1. Ouvrir `Dashboard_Imad.pbix` dans Power BI Desktop et montrer les quatre cartes.
2. Comparer les appareils, puis les courbes réelle et prévue.
3. Afficher la deuxième page pour expliquer l’énergie quotidienne et la tension moyenne.
4. Ouvrir Grafana sur http://localhost:3000 et sélectionner **MORED — Suivi Kafka**.
5. Expliquer que les mesures historiques sont rejouées dans Kafka pour simuler le temps réel.

Les fichiers de lancement Grafana se trouvent dans `plateforme/observabilite/README.md`.

## Questions fréquentes

**Pourquoi exclure mains du graphique des appareils ?** C’est le total mesuré du logement. L’ajouter aux appareils produirait un double comptage.

**Pourquoi le retard est-il vide ?** L’exporteur mesure le retard des groupes Kafka avec offsets validés. Le traitement Spark utilise ses propres checkpoints.

**Que signifie une MAE de 29,54 W ?** Sur les heures de test, l’écart absolu moyen entre prévision et mesure est d’environ 29,54 W.
