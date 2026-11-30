# Privacidad y seguridad de los datos

**Responsable:** Paloma (Oficial de Gobernanza y Seguridad)

## 1. Qué datos personales tenemos

El historial extendido de Spotify es **dato personal**: describe los hábitos de una persona identificable, con fecha y hora exactas, país, dispositivo e IP. Se obtuvo con la descarga de datos que Spotify ofrece a cada usuario (derecho de acceso), y cada dueño del historial lo cede voluntariamente al equipo **solo para este proyecto académico**.

Cada columna del lake tiene un nivel de clasificación en [catalogo.md](catalogo.md). Ese nivel también queda guardado en `ops.data_catalog.pii_level` y en la propiedad `gobernanza.pii_maximo` de cada tabla Delta.

| Nivel | Significado | Columnas (ejemplos) | Dónde puede vivir |
|---|---|---|---|
| **ALTO** | Identificador directo | `ip_addr` | **Solo en Bronce** |
| **MEDIO** | Seudónimo o cuasi-identificador: solo no identifica, combinado sí | `ip_hash`, `user_id`, `play_id`, `ts` / `played_at_*`, `conn_country`, `platform` / `platform_raw`, `incognito_mode`, `offline_timestamp` | Bronce y Plata; en Oro solo `user_id`, `country_code`, `played_at_utc`, `incognito_mode` (features de ML) |
| **BAJO** | Comportamiento a nivel reproducción | canción, artista, `ms_played`, `skipped`, `shuffle`, `reason_*` | Todas las capas |
| **NINGUNO** | Técnico, auditoría o agregado | URIs, columnas `_source_*`, conteos y tasas | Todas las capas |

**Datos de la cuenta que NO se ingieren (minimización).** El paquete de datos de Spotify trae, además del historial, archivos con identidad, correo, datos de pago, inferencias publicitarias, seguidores y bibliotecas: `Userdata.json`, `Identity.json`, `Identifiers.json`, `Payments.json`, `Inferences.json`, `Follow.json`, `YourLibrary.json`, `Playlist*.json` y `Wrapped*.json`. **Ninguno entra al lake**: la ingesta solo lee `Streaming_History_*.json`, y todos están en `.gitignore` para que nadie los suba por error.

## 2. Controles aplicados (privacidad desde el diseño)

| Principio | Cómo se cumple | Dónde | Prueba automática que lo verifica |
|---|---|---|---|
| **Minimización** | Solo se ingiere el historial de reproducción; Plata descarta `offline_timestamp`, `ip_addr` y los campos de audiolibro que no se usan. Oro solo trae agregados y las variables del modelo | `ingesta/bronze.py`, `transformacion/silver.py`, `gold.py` | `esquema_igual_al_catalogo:*` (ninguna columna nueva entra sin documentarse y clasificarse) |
| **Seudonimización de la IP** | `ip_hash = SHA-256(ip_addr + IP_SALT)`. Permite contar IPs distintas sin poder leerlas. La sal es secreta (variable de entorno, no está en el repositorio) | `transformacion/silver.py` | `sin_ip_en_claro`, `ip_hash_formato_sha256`, `ip_hash_lleva_sal` |
| **La IP no se filtra por otro lado** | Se busca cada IP real de Bronce dentro de los textos de Plata | `gobernanza/quality.py` | `sin_ip_real_dentro_de_textos` |
| **Oro sin PII directa** | Ninguna tabla de Oro tiene `ip_addr`, `ip_hash` ni `platform_raw` (que puede incluir el modelo del teléfono) | `transformacion/gold.py` | `sin_pii_directa_en_oro` |
| **Control de acceso por capa** | Políticas de MinIO por rol: BI y ML solo leen `gold/`; el equipo lee `silver/`, `gold/` y `ops/`; solo la cuenta del pipeline escribe y lee Bronce | `gobernanza/seguridad/*.json`, `setup_minio_access.sh` | El script comprueba que un usuario de BI recibe *Access Denied* en `bronze/` |
| **Datos crudos fuera de Git** | `.gitignore` excluye el historial, los demás archivos de la cuenta y `infra/.env` (sal y credenciales); el JSON se monta en el contenedor **solo lectura** | `.gitignore`, `infra/docker-compose.yml` | Revisión en cada PR |
| **Trazabilidad y auditoría** | Cada fila se rastrea a su archivo y lote; cada corrida, prueba y error queda en `ops.*`; Delta guarda el historial de versiones | `ops.pipeline_runs`, `ops.quality_checks`, `ops.ingestion_errors` | `columnas_de_auditoria`, `conciliacion_bronce_igual_plata_mas_rechazadas` |
| **Sin pérdida silenciosa** | Lo que no pasa la limpieza va a cuarentena con motivo, no se borra | `silver.spotify_plays_rejected` | `rechazadas_con_motivo_valido` |

## 3. Matriz de acceso

| Rol | Bronce (IP en claro) | Plata | Oro | Ops | Política de MinIO |
|---|---|---|---|---|---|
| Pipeline (Spark: ingesta, transformación, calidad) | Lectura y escritura | Lectura y escritura | Lectura y escritura | Lectura y escritura | `lakehouse-pipeline-escritura` |
| Gobernanza (Paloma) y Arquitecto (Mau) | Lectura (con la cuenta del pipeline, para auditar) | Lectura | Lectura | Lectura | `lakehouse-pipeline-escritura` |
| Ingeniería de datos y DevOps (Bernard, Mario, Ceci) | Solo a través del pipeline | Lectura | Lectura | Lectura | `lakehouse-interno-plata-oro-lectura` |
| BI (Queso) | No | No | **Solo lectura** | No | `lakehouse-consumo-oro-lectura` |
| ML (Pablo) | No | No | **Solo lectura** | No | `lakehouse-consumo-oro-lectura` |

Para crear las políticas y los usuarios (desde `infra/`, con MinIO arriba):

```bash
bash ../gobernanza/seguridad/setup_minio_access.sh
```

Si la imagen de MinIO no trae `mc`, se hace igual desde la consola (http://localhost:9011): *Identity → Policies → Create Policy* (pegar cada JSON de `gobernanza/seguridad/`) y *Identity → Users → Create User*.

## 4. Retención y derecho de supresión

- **Bronce** se conserva mientras dure el proyecto. Al terminar el curso, se apaga con `docker compose down -v`, que borra el volumen del lake.
- **Versiones viejas de Delta:** `VACUUM` (`transformacion/maintenance.py`) borra los archivos con más de 7 días que ya ninguna versión necesita.
- **Si un integrante retira su historial:** se borran sus filas de Bronce y se reconstruyen Plata y Oro, que se derivan completas en cada corrida. Luego se ejecuta `VACUUM` para que tampoco queden en versiones anteriores:

```python
from delta.tables import DeltaTable
DeltaTable.forPath(spark, "s3a://lakehouse/bronze/spotify_streaming").delete("_user_id = 'ana'")
# después: python -m orquestacion.run_pipeline --stage silver ; --stage gold ; VACUUM
```

## 5. Riesgos residuales y recomendaciones (hallazgos de gobernanza)

| # | Riesgo | Severidad | Recomendación | Responsable |
|---|---|---|---|---|
| R1 | `IP_SALT` tiene un valor por defecto (`cambia-esta-sal`). Con una sal conocida, el hash de una IPv4 se revierte probando las ~4 300 millones de IPs posibles en minutos | Alta | Cambiarla en `infra/.env` por un valor aleatorio largo (`openssl rand -hex 32`). `quality.py` muestra una advertencia si sigue la de defecto | Todos |
| R2 | MinIO usa las credenciales por defecto (`minioadmin`) y el pipeline entra como root | Media | Usar el usuario `svc-pipeline` del script de seguridad y cambiar la clave root en `.env` | Mau / Ceci |
| R3 | Jupyter se publica sin token en el puerto 8890 de todas las interfaces de red | Media | En `docker-compose.yml`, publicar solo en local: `"127.0.0.1:8890:8888"` (lo mismo para 9010/9011) | Mau |
| R4 | `user_id` usa el nombre del integrante (`mario`) | Baja | Usar un alias (`usuario_01`) si el tablero se va a mostrar fuera del equipo | Bernard |
| R5 | Las tablas de Oro son agregados de **una sola persona**: siguen siendo datos personales, aunque no tengan IP | Baja | No publicar el tablero en abierto; compartirlo solo con el equipo y el profesor | Queso |
| R6 | `incognito_mode` está en las features de ML. Es la señal de que el usuario pidió privacidad | Baja | Evaluar quitarla del modelo si no aporta (revisar su importancia en el modelo) | Pablo |

## 6. Marco normativo de referencia

- **México:** Ley Federal de Protección de Datos Personales en Posesión de los Particulares (principios de licitud, consentimiento, información, calidad, finalidad, lealtad, proporcionalidad y responsabilidad).
- **Unión Europea** (Spotify opera desde Suecia): RGPD. Artículo 5: minimización y limitación de la finalidad. Artículo 25: privacidad desde el diseño. Artículo 4(5) y considerando 26: la seudonimización reduce el riesgo, pero el dato sigue siendo personal.

Este proyecto es académico. Aun así, los controles se diseñaron como si el dato fuera de un cliente real.
