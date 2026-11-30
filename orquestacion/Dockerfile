# Imagen del orquestador: Airflow 3 (misma versión que la práctica de clase) + Docker SDK + deltalake.
# Spark NO se instala aquí: las etapas corren dentro del contenedor lh_spark (ver dags/lakehouse_spotify_dag.py).
ARG AIRFLOW_VERSION=3.3.1
FROM apache/airflow:${AIRFLOW_VERSION}
ARG AIRFLOW_VERSION

COPY requirements-airflow.txt /tmp/requirements-airflow.txt
# Se fija apache-airflow para que pip no lo cambie al resolver las dependencias extra
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt
