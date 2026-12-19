# Airflow dans l'image Spark du projet (mored/spark-gx) : les etapes lancent spark-submit directement,
# sans Docker dans Docker. Airflow est installe dans un environnement Python separe (/opt/airflow-venv)
# pour ne pas modifier les bibliotheques utilisees par Spark.
FROM base
USER root
ARG AIRFLOW_VERSION=3.4.1
RUN PY=$(python -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")') \
 && python -m venv /opt/airflow-venv \
 && /opt/airflow-venv/bin/pip install --no-cache-dir "apache-airflow[standard]==${AIRFLOW_VERSION}" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PY}.txt"
# le Python de Spark reste le premier dans le PATH ; la commande airflow est ajoutee a la fin
ENV AIRFLOW_HOME=/opt/airflow PATH=${PATH}:/opt/airflow-venv/bin
