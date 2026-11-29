# Spark 3.5.0 + Delta Lake 3.1.0 + conector S3A (MinIO), con los JAR ya descargados en la imagen
# (así el pipeline no necesita internet al correr y cualquiera del equipo lo replica igual).
FROM jupyter/pyspark-notebook:spark-3.5.0

# delta-spark (API de Python) y boto3 (crear el bucket en MinIO)
RUN pip install --no-cache-dir delta-spark==3.1.0 boto3

# Pre-calienta la caché de Ivy: descarga Delta y hadoop-aws una sola vez, al construir la imagen
RUN python -c "from pyspark.sql import SparkSession; \
s = SparkSession.builder.master('local[1]') \
 .config('spark.jars.packages', 'io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4') \
 .getOrCreate(); s.range(1).count(); s.stop()"

WORKDIR /home/jovyan
