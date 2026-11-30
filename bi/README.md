# BI (Analista de Datos / Desarrollador BI): Queso

Tablero en Power BI construido sobre la **capa Oro** del lakehouse. Compara dos historiales de Spotify cargados en el mismo lake: el de Mario y el dump que compartió la maestra.

## Qué hay en esta carpeta

| Archivo | Qué es |
|---|---|
| `DM_proyectofinal.pbix` | El tablero de Power BI |
| `export_gold.py` | Lee las tablas de Oro directo de MinIO y las exporta a CSV para Power BI |
| `data/` | Los CSV exportados. Está en el `.gitignore`: traen historial de escucha y no se suben |

## Flujo

```
MinIO (gold/*, Delta Lake) -> export_gold.py (deltalake, sin Spark) -> bi/data/*.csv -> Power BI
```

El tablero usa solo cinco tablas de Oro: `monthly_summary`, `top_artists`, `top_tracks`, `hour_dow_activity` y `platform_summary`. Todas traen `user_id`, así que un mismo archivo sirve para varios usuarios.

## Cómo reproducirlo

1. Con el lake levantado y el pipeline corrido (ver el README raíz), cargar el dump de la maestra como segundo usuario. Sus archivos van en `data/maestra/` con `maestra_` después de `Streaming_History_` en el nombre, porque Bronce se salta archivos que ya cargó con el mismo nombre:

```bash
docker compose exec spark python -m orquestacion.run_pipeline --user-id maestra --source-dir /home/jovyan/lakehouse/data/maestra
```

2. Exportar Oro a CSV, desde `infra/`:

```bash
docker compose exec spark bash -c "pip install -q 'deltalake==0.18.2' && python bi/export_gold.py --endpoint http://minio:9000"
```

Se usa `deltalake` 0.18.2 porque las versiones 1.x no son compatibles con el `pyarrow` que trae la imagen de Spark. El script imprime un resumen por usuario y valida a Mario contra las cifras de referencia (426,187 reproducciones).

3. Abrir `DM_proyectofinal.pbix` en Power BI Desktop (solo Windows). Si los CSV cambian de ruta: Transformar datos → Configuración de origen de datos → Cambiar origen.

## El tablero

Una página, con un segmentador de usuario.

| Visual | Fuente | Pregunta que responde |
|---|---|---|
| Matriz "Dos formas de escuchar Spotify" | `monthly_summary`, `top_artists` | Resumen del usuario: reproducciones, horas, minutos por reproducción, % de streams, tasa de saltos, artistas, concentración |
| Horas escuchadas por año (escala logarítmica) | `monthly_summary` | Cómo cambió la escucha de cada uno en el tiempo |
| Top 10 artistas por horas | `top_artists` | Qué escucha |
| Top 10 canciones | `top_tracks` | Qué escucha |
| % de horas en sus 10 artistas favoritos | `top_artists` | Qué tan concentrado o disperso es su gusto |
| % de reproducciones por día y hora | `hour_dow_activity` | Cuándo escucha |
| Horas por dispositivo | `platform_summary` | Desde dónde escucha |

La escala logarítmica en la línea anual es para que se vean los dos usuarios: Mario tiene 32 veces más reproducciones que la maestra. Por lo mismo, el mapa de calor usa el porcentaje de las reproducciones de cada usuario y no el conteo.

Medidas DAX: `Reproducciones`, `Horas`, `Min por reproduccion`, `% Streams`, `Tasa de saltos 2022+`, `Artistas distintos`, `Concentracion top 10` y `% del usuario`.

## Hallazgos

| | Mario | Maestra |
|---|---|---|
| Periodo | jul 2019 a oct 2026 | ene 2016 a mar 2026 |
| Reproducciones | 426,187 | 13,019 |
| Horas | 13,970.7 | 679.5 |
| Minutos por reproducción | 1.97 | 3.13 |
| Artistas distintos | 11,424 | 1,299 |
| Top 10 artistas, % de horas | 14.2 % | 27.8 % |
| Hora pico | 23:00 | 12:00 |
| Dispositivo principal | Android | Windows |

- Mario explora: 11 mil artistas y su top 10 pesa 14 % de sus horas. La maestra es más fiel a sus artistas, casi el doble de concentración.
- Mario cambia de canción mucho más rápido: menos de 2 minutos por reproducción contra más de 3.
- La maestra escucha al mediodía, entre semana y en Windows. Mario de noche y desde el celular o el Xbox.
- La maestra fue dejando Spotify: 128 horas en 2016 y 5 en 2025.

## Limitaciones

- **Tasa de saltos solo desde 2022.** En los registros anteriores Spotify no llenaba el campo `skipped` y Plata lo toma como "no saltada", así que de 2019 a 2021 sale 0 % para los dos usuarios. La medida del tablero solo cuenta desde 2022. Por lo mismo, la tasa de saltos por dispositivo (Xbox 4.7 % contra Android 45.6 %) puede estar sesgada por los años en que se usó cada uno.
- **No hay género musical** en el historial extendido. En su lugar se usa top de artistas.
- Power BI Desktop solo corre en Windows.
