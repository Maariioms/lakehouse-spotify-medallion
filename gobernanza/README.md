# Gobernanza y Seguridad (Oficial de Gobernanza y Seguridad): Paloma

Define esquemas, catálogo, linaje, privacidad y pruebas de calidad. **Ya hay una base lista** para extender.

## Qué ya existe
`quality.py` ejecuta **15 pruebas automáticas** por capa y guarda cada resultado en `s3a://lakehouse/ops/quality_checks`
(columnas: `run_id, layer, check_name, passed, observed, expected, checked_at`). Con `strict` (por defecto) una prueba fallida detiene el pipeline.

| Capa | Pruebas |
|---|---|
| Bronce | tiene filas · columnas de auditoría presentes · `ts` sin nulos |
| Plata | conciliación Bronce = Plata + rechazadas · `play_id` único · campos obligatorios sin nulos · `ms_played` no negativo · fechas en rango · **sin IP en claro** · plataformas sin clasificar < 1% |
| Oro | suma mensual = música de Plata · `skip_rate` entre 0 y 1 · ranking de artistas único · una fila de features por reproducción · **sin fuga del target** |

Otras evidencias que ya genera el pipeline:
- `ops/pipeline_runs`: bitácora de cada etapa (estado, inicio, fin, filas).
- `ops/ingestion_errors`: archivos que no se pudieron leer, con la causa.
- `silver/spotify_plays_rejected`: filas rechazadas con su motivo (`duplicado`, `ts_invalido`, ...).
- **Historial de Delta** (versiones y operaciones de cada tabla): `DeltaTable.forPath(spark, ruta).history()`.

## Qué falta (lo pide la rúbrica: "evidencia de catálogo de datos y mapeo de linaje")
- [ ] **Catálogo / diccionario de datos:** una tabla (por ejemplo en `gobernanza/catalogo.md` o `.csv`) con cada tabla y columna: tipo, descripción, capa, si es dato personal.
- [ ] **Linaje:** diagrama o tabla que muestre de qué tabla sale cada tabla (Bronce, Plata, Oro) y qué transformación aplica. Una base: `bronze → silver (silver.py) → gold (gold.py)`.
- [ ] **Clasificación de privacidad:** la IP y el historial de escucha son datos personales; ya se aplica minimización y seudonimización (`ip_hash` con sal). Documentar el criterio y quién accede a Bronce.
- [ ] Más pruebas si se quiere (por ejemplo, valores permitidos de `reason_start`, rangos de `ms_played`).

## Cómo correr las pruebas
```bash
cd infra
docker compose exec spark python -m orquestacion.run_pipeline --stage quality
```
