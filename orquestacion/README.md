# Orquestación, CI/CD y monitoreo (Ingeniero DevOps / MLOps): Ceci

Automatiza el pipeline completo con **Apache Airflow 3.3.1** (la misma versión que la práctica de clase), lo valida en cada push
con **GitHub Actions** y vigila la salud del pipeline y del almacenamiento. Cumple el requisito de la rúbrica de
**"automatización del flujo sin ejecuciones manuales"**: el DAG corre solo todos los días con `cron`.

## Contenido de la carpeta

| Archivo | Qué hace |
|---|---|
| `dags/lakehouse_spotify_dag.py` | DAG `lakehouse_spotify_medallion`: 8 etapas + salud, cron, reintentos con backoff, política de fallos |
| `run_pipeline.py` | CLI que corre una etapa o todas. Acepta `--run-id` y distingue los errores de datos (código de salida 2) |
| `stages.py` | Lista de etapas en orden. La comparten el CLI, el DAG y el monitoreo |
| `model_ops.py` | Etapas `ml_train` (entrena `ml/train.py`, compuerta de AUC, registro del modelo en MinIO, bitácora `ops/ml_model_runs`) y `bi_export` (corre `bi/export_gold.py`) |
| `health_check.py` | Reporte de salud: bitácora `ops/pipeline_runs`, espacio en disco y capas no vacías |
| `alerts.py` | Alertas: log con nivel ERROR y webhook opcional (`ALERT_WEBHOOK_URL`) |
| `Dockerfile`, `requirements-airflow.txt` | Imagen del orquestador: Airflow, Docker SDK y `deltalake` |
| `requirements-ci.txt`, `tests/` | Pruebas del DAG y del reporte de salud que corre el CI |
| `../.github/workflows/ci.yml` | CI en GitHub Actions |

## Flujo de orquestación

```mermaid
flowchart LR
    CRON["cron 0 3 * * *<br/>(03:00 CDMX)"] --> B
    B[bronze<br/>JSON → Bronce] --> S[silver<br/>limpieza, sin IP] --> G[gold<br/>6 tablas BI/ML]
    G --> Q[quality<br/>42 pruebas] --> C[catalog<br/>catálogo y linaje] --> M[maintenance<br/>OPTIMIZE / VACUUM]
    M --> ML[ml_train<br/>3 modelos + compuerta AUC<br/>+ registro en MinIO] --> BI[bi_export<br/>Oro → CSV Power BI]
    BI --> H[health_check<br/>trigger_rule = all_done]
    B & S & G & Q & C & M & ML & BI -. "docker exec lh_spark<br/>run_pipeline --stage X --run-id {run_id}" .-> SP[(Spark + Delta<br/>MinIO)]
    H -. lee ops/pipeline_runs<br/>y las capas .-> SP
    B & S & G & Q & C & M & ML & BI & H -. on_failure_callback .-> AL[Alerta:<br/>log ERROR + webhook opcional]
```

- **Etapas y dependencias:** `bronze → silver → gold → quality → catalog → maintenance → ml_train → bi_export → health_check`. Es un flujo lineal: cada capa lee la anterior, `quality` revisa las tres capas, `catalog` publica el catálogo solo si los datos pasaron las pruebas, `maintenance` compacta, y al final se consumen los datos de Oro: se reentrena el modelo y se exportan los CSV del tablero. Así el modelo y el tablero **nunca** se alimentan de datos que no pasaron las pruebas.
- **Cómo se ejecuta cada etapa:** Airflow no instala Spark. Cada tarea hace `docker exec` en el contenedor `lh_spark` por el socket de Docker, ahí corre `python -m orquestacion.run_pipeline --stage <etapa>` y el log de Spark aparece en el log de la tarea. Todas las etapas reciben el `run_id` de Airflow, así que una corrida del DAG queda como **una sola corrida** en `ops/pipeline_runs`.
- **Programación:** `PIPELINE_SCHEDULE` (por defecto `0 3 * * *`, todos los días a las 03:00 hora de Ciudad de México), con `catchup=False` y `max_active_runs=1`.
- **Reintentos:** 3 por tarea (`PIPELINE_RETRIES`) con backoff exponencial: 1 min, luego ~2 y ~4 min, con un tope de 15 min. Cada etapa tiene un timeout de 60 min.
- **Parámetros** (*Trigger DAG w/ config*): `source_dir`, `user_id` y `strict`. Las rutas, credenciales y el nombre del contenedor salen de variables de entorno (`infra/.env`).

### Política de fallos

| Situación | Código de `run_pipeline` | Qué hace el DAG |
|---|---|---|
| MinIO o Spark caídos, contenedor detenido, timeout, bug | `1` | **Reintenta** con backoff y, si se agotan los reintentos, falla y manda alerta |
| Pruebas de calidad falladas (`quality`), carpeta de origen sin JSON (`bronze`), modelo bajo el umbral de AUC (`ml_train`) | `2` | **Falla sin reintentar** (los mismos datos vuelven a fallar) y manda alerta. `catalog` y `maintenance` quedan en `upstream_failed`: no se publica el catálogo ni se compacta un lake con datos malos |
| Bronce sin archivos nuevos | `0` | **No es un fallo**: registra 0 filas y las demás capas se reconstruyen (todo es idempotente) |
| Cualquier etapa falla | — | `health_check` corre de todos modos (`all_done`), deja evidencia y falla si el estado es ERROR |

Para que una prueba de calidad fallida o un modelo bajo el umbral **no** detengan el pipeline, dispara el DAG con `{"strict": false}`.

## MLOps: entrenamiento, compuerta y registro del modelo

La etapa `ml_train` automatiza el modelo de Pablo (`ml/train.py`) en cada corrida:

1. **Entrena y compara** línea base, Regresión Logística y Gradient Boosting sobre `gold/ml_skip_features`, con split temporal 80/20.
2. **Compuerta de calidad:** el ganador debe tener AUC-ROC ≥ `ML_MIN_AUC` (por defecto 0.60) y superar a la línea base. Si no, la tarea falla con código 2 (sin reintentos) y manda alerta.
3. **Registro de modelos en MinIO:** `s3://lakehouse/models/skip_model/<run_id>/` guarda `model.pkl` y `metrics.json` de **cada** corrida (versionado). `models/skip_model/latest/` solo se actualiza si el modelo pasó la compuerta.
4. **Bitácora de experimentos:** una fila por entrenamiento en `ops/ml_model_runs` (modelo, AUC, F1, exactitud vs. línea base, filas, umbral, promovido, ruta del artefacto). Está documentada en el catálogo de gobernanza.
5. **Monitoreo:** `health_check` muestra el último modelo y da WARN si no se promovió.

Después, `bi_export` corre `bi/export_gold.py` y deja los CSV en `bi/data/` (ignorada por git), listos para *Actualizar* en Power BI.

```bash
docker compose exec spark python -m orquestacion.run_pipeline --stage ml_train    # solo reentrenar
docker compose exec spark python -m orquestacion.run_pipeline --stage bi_export   # solo exportar para BI
docker compose exec spark python -m ml.predict --input entrada.csv --output predicciones.csv   # inferencia
```

## Monitoreo y alertas

`health_check.py` es la última tarea del DAG y también se puede correr a mano. No usa Spark: lee las tablas Delta con `deltalake`.

- **Bitácora (`ops/pipeline_runs`):** muestra la última corrida, el estado, la duración, las filas y los intentos de cada etapa, los fallos de los últimos 7 días y la antigüedad de la capa Oro (WARN si pasa de `MAX_STALENESS_HOURS`, por defecto 30 h).
- **Almacenamiento:** revisa el espacio libre del volumen de MinIO (montado en solo lectura; ERROR si queda menos de `MIN_FREE_GB`, por defecto 2 GB) y el tamaño en MB de cada capa del bucket. También comprueba que **cada tabla de Bronce, Plata y Oro exista y tenga filas**. La única excepción es `silver/spotify_plays_rejected`, que puede quedar vacía si no hubo rechazos.
- **Estado global:** `OK`, `WARN` o `ERROR`. El reporte en JSON se guarda en `/opt/airflow/logs/health/latest.json`.
- **Alertas:** `on_failure_callback` en cada tarea escribe un log con nivel ERROR (DAG, tarea, intento, run_id, error y enlace al log). Si `ALERT_WEBHOOK_URL` tiene un valor, también manda `{"text": ...}` a ese webhook (Slack, Discord con `/slack` al final, Google Chat o Teams). Los reintentos solo dejan un WARNING. **El repositorio no incluye ningún webhook ni credencial.**

## Puertos

| Servicio | Puerto en tu máquina | Nota |
|---|---|---|
| MinIO API / consola | 9010 / 9011 | ya existía (Mau) |
| Jupyter / Spark UI | 8890 / 4041 | ya existía (Mau) |
| **Airflow (interfaz web y API)** | **8095** | nuevo; dentro de la red es `airflow-apiserver:8080` |
| Postgres de Airflow | (ninguno) | solo dentro de la red `lakehouse`, no se expone |

## Cómo levantar el stack

```bash
cd infra
cp .env.example .env          # si aún no lo tienes; cambia AIRFLOW_ADMIN_PASSWORD, AIRFLOW_JWT_SECRET, IP_SALT y SPOTIFY_DIR
docker compose up -d --build  # MinIO + Spark + Postgres + Airflow (la primera vez tarda unos minutos)
docker compose ps             # airflow-init debe quedar "exited (0)" y el resto "healthy" / "running"
```

Si ya tenías MinIO y Spark corriendo, `docker compose up -d --build` solo crea los servicios nuevos de Airflow. `minio` y `spark` no cambiaron, así que no se recrean.

## Cómo ver y correr el DAG

1. Abre <http://localhost:8095> y entra con `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` de tu `.env`.
2. Busca el DAG **`lakehouse_spotify_medallion`**. Queda activo al crearse (`AIRFLOW_DAGS_PAUSED=false`) y corre solo con el cron.
3. Para correrlo en este momento, usa *Trigger*. En **Graph** ves las 7 tareas, y en cada tarea, **Logs** muestra la salida de Spark.

Desde la terminal:

```bash
cd infra
docker compose exec airflow-scheduler airflow dags list | grep lakehouse
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags trigger lakehouse_spotify_medallion
docker compose exec airflow-scheduler airflow dags trigger lakehouse_spotify_medallion --conf '{"strict": false}'
docker compose exec airflow-scheduler python -m orquestacion.health_check        # reporte de salud a mano
docker compose exec airflow-scheduler cat /opt/airflow/logs/health/latest.json   # último reporte en JSON
```

Sin Airflow, la misma ejecución manual de siempre sigue funcionando: `docker compose exec spark python -m orquestacion.run_pipeline`.

## Cómo correr el CI localmente

El workflow `.github/workflows/ci.yml` corre en cada push y pull request. Tiene dos jobs:

1. **python:** `python -m compileall` sobre todo el código, instalación de Airflow 3.3.1 con sus constraints oficiales, `airflow dags list-import-errors` y `airflow dags list`, y `pytest orquestacion/tests` (DAG y reporte de salud sobre un lake de juguete).
2. **docker:** `docker compose config` sobre `infra/docker-compose.yml`, build de la imagen del orquestador (se prueba importando el DAG dentro del contenedor) y build de la imagen de Spark. **No publica imágenes**, porque no hay credenciales de registro.

Para reproducirlo en tu máquina, desde la raíz del repo:

```bash
python3 -m venv .venv && source .venv/bin/activate
python -m compileall -q common ingesta transformacion gobernanza orquestacion ml bi
PY=$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
pip install "apache-airflow==3.3.1" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.1/constraints-${PY}.txt"
pip install "apache-airflow==3.3.1" -r orquestacion/requirements-ci.txt
AIRFLOW_HOME=$PWD/.airflow PYTHONPATH=$PWD pytest orquestacion/tests -v
(cd infra && docker compose config -q && echo "compose OK")
docker build -t lakehouse-airflow:ci orquestacion
```

Para correr el workflow tal cual en tu máquina, puedes usar [`act`](https://github.com/nektos/act) (`act push`). Si no, haz push a GitHub y revisa la pestaña **Actions**.

## Decisiones y limitaciones

- **Socket de Docker:** Airflow necesita `/var/run/docker.sock` para hacer `docker exec` en `lh_spark`. Es cómodo en local, pero da control total sobre Docker. En producción se usaría un cluster de Spark con `SparkSubmitOperator` o `KubernetesPodOperator`. En Linux pon `DOCKER_GID=$(stat -c %g /var/run/docker.sock)` en `.env`.
- Si una tarea llega al timeout, Airflow la marca como fallida, pero el proceso dentro de `lh_spark` puede seguir hasta terminar. El siguiente intento es seguro porque las etapas son idempotentes.
- `ml_train` corre en el mismo contenedor de Spark (scikit-learn viene en la imagen; `deltalake==0.18.2` se instala en `infra/Dockerfile`). Después de jalar estos cambios hay que reconstruir la imagen: `docker compose up -d --build spark`.
- El tablero `.pbix` se abre en Power BI Desktop (Windows), que no se puede automatizar en Docker: el pipeline deja los CSV listos y el tablero solo se *Actualiza*.
