"""Chaine MORED : Silver -> Gold -> modele -> export Power BI, pour un run_id Bronze.

Un clic (Trigger avec le run_id affiche par l'ingestion Bronze) lance les quatre etapes dans l'ordre.
Chaque etape est un spark-submit ; si une etape echoue, les suivantes ne sont pas lancees (upstream_failed).
"""
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, chain

# memes reglages que le service "silver" de docker-compose.yml
SPARK_SUBMIT = " ".join([
    "/usr/local/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1500m",
    "--packages", "io.delta:delta-spark_2.13:4.0.0",
    "--conf", "spark.jars.ivy=/cache/ivy",
    "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
    "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "--conf", "spark.sql.shuffle.partitions=8",
    "--conf", "spark.sql.session.timeZone=UTC",
])

ETAPES = [("silver", "silver.py"), ("gold", "gold.py"), ("modele", "ml_gold.py"), ("export_powerbi", "export_powerbi.py")]

with DAG(
    dag_id="mored_chaine",
    description="Silver -> Gold -> modele GBT -> export Power BI",
    schedule=None,                       # lance a la main (bouton Trigger)
    is_paused_upon_creation=False,       # pret des le demarrage : pas besoin de l activer
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,                   # un seul passage a la fois : la memoire du PC est limitee
    params={"run_id": Param(type="string", pattern=r"^\d{8}_\d{6}$",
                            description="run_id de la table Bronze, par exemple 20261213_220632")},
    default_args={"retries": 0},
    tags=["mored"],
) as dag:
    taches = [
        BashOperator(
            task_id=nom,
            # le run_id passe par une variable d'environnement (verifie par le motif ci-dessus)
            bash_command=f'{SPARK_SUBMIT} /work/spark/{script} "$RUN_ID"',
            env={"RUN_ID": "{{ params.run_id }}", "MLFLOW_RUN_NAME": "airflow-{{ params.run_id }}"},
            append_env=True,
        )
        for nom, script in ETAPES
    ]
    chain(*taches)
