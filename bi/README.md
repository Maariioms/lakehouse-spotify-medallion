# BI (Analista de Datos / Desarrollador BI): Queso

Conecta la **capa Oro** a una herramienta de BI (Power BI, Tableau, Looker Studio o Apache Superset) y construye el tablero final.

## Tablas de Oro listas para el tablero
Todas en `s3a://lakehouse/gold/<tabla>`, ya agregadas y pequeñas (consultas rápidas).

| Tabla | Filas | Para qué KPI |
|---|---:|---|
| `monthly_summary` | 88 | **Tendencias de reproducción** por mes: reproducciones, streams, horas, artistas únicos, tasa de saltos |
| `top_artists` | 11,424 | **Top artistas** por horas escuchadas (`rank`) |
| `top_tracks` | 31,553 | **Top canciones** (`rank`) |
| `hour_dow_activity` | 168 | **Cuándo se escucha**: mapa de calor día de la semana por hora |
| `platform_summary` | 5 | **Desde qué dispositivo** se escucha y su tasa de saltos |

Columnas en [`../transformacion/README.md`](../transformacion/README.md#oro-gold).

## Cifras de referencia (para validar que el tablero cuadra)
426,187 reproducciones de música · 13,970.7 horas · tasa de saltos 33.41% · 274,309 streams de 30 s o más · top 1: Bad Bunny (625.9 horas).

## Cosas a tener en cuenta
- **No hay género musical** en los datos (el enunciado menciona "géneros top"): para ese KPI hay que enriquecer con la API de Spotify, o sustituirlo por top artistas.
- `day_of_week`: 1 = lunes ... 7 = domingo. `hour_local` es hora de la Ciudad de México.
- Los podcasts (156 filas) quedan fuera de Oro.
- La tasa de saltos varía mucho por dispositivo (Android 45.6%, Windows 60%, Xbox 4.7%, iOS ~0%): buen insight para el tablero.

## Cómo conectarse
- **Superset / Power BI / Tableau:** leen archivos Delta/Parquet o necesitan un motor SQL encima. Opciones: exportar las tablas de Oro a CSV o a una base (por ejemplo ClickHouse, como en clase), o usar un conector Delta.
- **Desde Python:** `deltalake` con el endpoint de MinIO (ver el README raíz).
- Entregable: enlace o archivo del tablero interactivo con KPIs claros, visualmente atractivo y sin filtros rotos.
