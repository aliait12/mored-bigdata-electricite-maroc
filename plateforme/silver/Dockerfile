# Image Spark deja presente + Great Expectations (telecharge depuis PyPI a la construction)
FROM quay.io/jupyter/pyspark-notebook:spark-4.0.0
# pandas et numpy de l'image sont conserves (versions compatibles avec Spark 4.0.0)
# mlflow-skinny : client MLflow leger, pour enregistrer les essais de ml_gold.py
RUN pip install --no-cache-dir "great_expectations==1.25.0" "pandas==2.2.3" "numpy==2.2.6" "mlflow-skinny==3.18.2"
