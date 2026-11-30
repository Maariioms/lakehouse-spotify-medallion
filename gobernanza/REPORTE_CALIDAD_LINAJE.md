# Reporte de Calidad y Linaje de Datos

**Entregable de Gobernanza y Seguridad · Paloma**

Este reporte reúne la evidencia que pide la rúbrica (*"evidencia de catálogo de datos y mapeo de linaje"*). La gobernanza no está solo escrita en documentos: está **implementada como código** y se ejecuta en cada corrida del pipeline.

| Pieza | Archivo | En el lake |
|---|---|---|
| Catálogo / diccionario de datos (12 tablas, 147 columnas, clasificación PII) | [catalogo.md](catalogo.md) · [catalogo.csv](catalogo.csv) · fuente: [`catalog.py`](catalog.py) | `ops.data_catalog` + `TBLPROPERTIES` de cada tabla |
| Linaje a nivel tabla, columna y fila | [linaje.md](linaje.md) | `ops.data_lineage`, historial de Delta |
| Pruebas de calidad automáticas (42) | [`quality.py`](quality.py) | `ops.quality_checks` |
| Privacidad, acceso y riesgos | [privacidad.md](privacidad.md) · [`seguridad/`](seguridad/) | Políticas de MinIO por capa |
| Reporte de la última corrida (generado) | `reporte/reporte_ultima_corrida.md` | se genera a partir de `ops.*` |

## 1. Cómo se integra en el pipeline

```
bronze → silver → gold → quality → catalog → maintenance
                            │          │
                            │          ├─ ops.data_catalog   (una fila por columna, con el tipo REAL leído del lake)
                            │          ├─ ops.data_lineage   (aristas origen → destino)
                            │          ├─ TBLPROPERTIES      (capa, dueño, PII, acceso, origen en cada tabla Delta)
                            │          └─ reporte/reporte_ultima_corrida.md
                            └─ ops.quality_checks (42 pruebas; con strict, una falla detiene el pipeline)
```

```bash
cd infra
docker compose exec spark python -m orquestacion.run_pipeline                 # todo, incluye quality y catalog
docker compose exec spark python -m orquestacion.run_pipeline --stage quality # solo pruebas
docker compose exec spark python -m orquestacion.run_pipeline --stage catalog # catálogo, linaje y reporte
docker compose exec spark python -m gobernanza.catalog --docs                 # regenera catalogo.md / .csv
```

**El catálogo es un contrato.** `quality.py` compara las columnas reales de cada tabla con las documentadas en `catalog.py`. Si alguien agrega, quita o renombra una columna sin documentarla y clasificarla, la prueba `esquema_igual_al_catalogo:<tabla>` falla y el pipeline se detiene. Así el catálogo no se queda desactualizado.

## 2. Pruebas de calidad por capa y dimensión

Las 15 pruebas originales se ampliaron a **42**. Cada una guarda `observed` y `expected` en `ops.quality_checks`.

| Dimensión | Bronce | Plata | Oro |
|---|---|---|---|
| **Completitud** | `tiene_filas`, `ts_nulo`, `columnas_de_auditoria` | `campos_obligatorios_sin_nulos`, `canciones_con_artista` | `target_binario_sin_nulos` |
| **Unicidad** | | `play_id_unico` | `ranking_artistas_unico`, `ranking_canciones_unico` |
| **Validez (rangos)** | | `ms_played_no_negativo`, `ms_played_menor_a_6h`, `fechas_en_rango_razonable`, `hora_dia_mes_en_rango` | `skip_rate_entre_0_y_1` |
| **Validez (dominios y formatos)** | | `content_type_valores_permitidos`, `reason_start_en_catalogo`, `reason_end_en_catalogo`, `country_code_formato_iso2`, `plataformas_sin_clasificar_menos_de_1pct`, `rechazadas_con_motivo_valido` | |
| **Consistencia entre capas** | | `conciliacion_bronce_igual_plata_mas_rechazadas`, `is_stream_coherente_con_30s` | `mensual_suma_igual_musica_de_plata`, `horas_mensuales_igual_plata`, `hour_dow_activity_suma_igual_musica_de_plata`, `platform_summary_suma_igual_musica_de_plata` |
| **Privacidad** | | `sin_ip_en_claro`, `ip_hash_formato_sha256`, `ip_hash_lleva_sal`, `sin_ip_real_dentro_de_textos` | `sin_pii_directa_en_oro` |
| **ML** | | | `features_una_fila_por_reproduccion_de_musica`, `features_sin_fuga_del_target` |
| **Contrato de esquema** | `esquema_igual_al_catalogo:bronze.spotify_streaming` | `…:silver.spotify_plays`, `…:silver.spotify_plays_rejected` | `…:gold.<cada una de las 6 tablas>` |
| **Total** | **4** | **21** | **17** |

Todas las pruebas nuevas están en `gobernanza/quality.py`.

## 3. Resultados de la prueba (ejecución completa con datos reales)

El pipeline completo (Bronce → Plata → Oro → Calidad → Catálogo) se ejecutó con el historial de Spotify que está en el proyecto: 3 archivos (2 de audio y 1 de video), **13 144 reproducciones entre 2016 y 2026**.

| Capa | Tabla | Filas |
|---|---|---|
| Bronce | `spotify_streaming` | 13 144 |
| Plata | `spotify_plays` | 13 083 |
| Plata | `spotify_plays_rejected` | 61 (38 `sin_contenido`, 23 `duplicado`) |
| Oro | `monthly_summary` / `top_artists` / `top_tracks` | 112 / 1 299 / 3 391 |
| Oro | `hour_dow_activity` / `platform_summary` / `ml_skip_features` | 158 / 6 / 13 019 |

- **Conciliación:** 13 144 = 13 083 + 61.
- **Idempotencia:** en una segunda ingesta se cargaron 0 filas nuevas.
- **Resultado: 42 de 42 pruebas pasaron** (4 de Bronce, 21 de Plata, 17 de Oro). Los 147 tipos documentados en el catálogo coinciden con los tipos reales del lake.

### Problemas que las pruebas encontraron y se corrigieron

| # | Prueba que falló | Qué pasaba | Corrección |
|---|---|---|---|
| 1 | `plataformas_sin_clasificar_menos_de_1pct` (1 557 filas, 11.9 %) | Spotify reporta el reproductor web como `WebPlayer (websocket RFC6455)` y como `cast`. `silver.py` solo buscaba `web_player`, así que esas filas caían en "Otro". Además, `web_player windows 10;chrome …` se clasificaba como Windows | En `platform_family` se agregaron `webplayer` y `cast`, y la regla de Web se evalúa antes que la de Windows. Después: 0 filas sin clasificar |
| 2 | `sin_ip_escondida_en_texto` (primera versión de la prueba) | Falso positivo: la versión de Chrome (`120.0.0.0`) parece una IP | La prueba se rediseñó: ahora busca las **IPs reales** de Bronce dentro de los textos de Plata (`sin_ip_real_dentro_de_textos`), y se agregó `ip_hash_lleva_sal` |

Esto demuestra para qué sirven las pruebas: detectaron un error real de clasificación que habría distorsionado el KPI de *uso por plataforma* del tablero.

## 4. Linaje (resumen)

```mermaid
flowchart LR
    J["JSON Streaming_History_*"] -->|bronze.py| B["bronze.spotify_streaming"]
    J -.->|errores| E["ops.ingestion_errors"]
    B -->|silver.py| S["silver.spotify_plays"]
    B -->|silver.py| R["silver.spotify_plays_rejected"]
    S -->|gold.py| G["gold: monthly_summary · top_artists · top_tracks<br/>hour_dow_activity · platform_summary"]
    S -->|gold.py| F["gold.ml_skip_features"]
    G --> BI["Tablero BI"]
    F --> ML["Modelo ML"]
    B & S & G & F -.->|quality.py| Q["ops.quality_checks"]
    B & S & G & F -.->|catalog.py| C["ops.data_catalog · ops.data_lineage"]
```

El detalle por columna y por fila está en [linaje.md](linaje.md).

## 5. Privacidad (resumen)

- La IP (único identificador directo, PII **ALTO**) **solo existe en Bronce**. En Plata se reemplaza por `ip_hash` (SHA-256 con sal secreta) y en Oro no aparece.
- Hay 5 pruebas automáticas de privacidad en cada corrida.
- El acceso se controla por capa con políticas de MinIO: BI y ML solo pueden leer `gold/`.
- Los archivos de la cuenta de Spotify que no se necesitan (identidad, pagos, inferencias…) no se ingieren y están en `.gitignore`.
- Los riesgos residuales y su responsable están en [privacidad.md §5](privacidad.md#5-riesgos-residuales-y-recomendaciones-hallazgos-de-gobernanza).
