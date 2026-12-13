# Image Spark deja presente + Great Expectations (telecharge depuis PyPI a la construction)
FROM quay.io/jupyter/pyspark-notebook:spark-4.0.0
# pandas et numpy de l'image sont conserves (versions compatibles avec Spark 4.0.0)
RUN pip install --no-cache-dir "great_expectations==1.25.0" "pandas==2.2.3" "numpy==2.2.6"
