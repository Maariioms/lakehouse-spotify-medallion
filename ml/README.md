# Machine Learning (Ingeniero de ML): Pablo

Modelo predictivo conectado a la capa Oro. **Propuesta ya preparada: predecir si una canción se va a saltar.**

## Datos listos
Tabla `s3a://lakehouse/gold/ml_skip_features`: una fila por reproducción de música (**426,187 filas**), con el target `target_skipped`
(1 = se saltó, 0 = no). El 33.4% son saltos.

| Columna | Tipo | Qué es |
|---|---|---|
| `play_id` | texto | identificador único de la reproducción |
| `user_id` | texto | dueño del historial |
| `played_at_utc` | timestamp | momento de la reproducción (úsalo para dividir **por tiempo**) |
| `year`, `month`, `day_of_week`, `hour_local` | enteros | cuándo (hora local; `day_of_week`: 1 = lunes ... 7 = domingo) |
| `platform_family` | texto | Android, iOS, Windows, Xbox, TV / Partner, Web, ... |
| `country_code` | texto | país de la conexión (`Desconocido` si no se sabe) |
| `content_type` | texto | `track` (aquí siempre) |
| `artist_name`, `track_uri` | texto | artista y canción (alta cardinalidad) |
| `reason_start` | texto | cómo empezó la reproducción (`fwdbtn`, `trackdone`, `clickrow`, ...) |
| `shuffle`, `offline`, `incognito_mode` | booleano | modo de reproducción |
| `prev_skipped` | booleano | si la reproducción **anterior** se saltó |
| `minutes_since_prev` | decimal | minutos desde la reproducción anterior |
| `artist_plays_before`, `track_plays_before` | entero | cuántas veces se había escuchado ese artista / esa canción **antes** |
| **`target_skipped`** | **0 / 1** | **el target** |

## Ojo con la fuga de información
- Se excluyeron a propósito `ms_played` y `reason_end` (dicen cuánto duró y cómo terminó la reproducción, o sea, el target) y `skipped`.
  **No los vuelvas a agregar desde Plata.**
- Todo lo "anterior" (`prev_skipped`, `artist_plays_before`, ...) usa solo el pasado. Divide los datos **por tiempo** (entrenar con lo antiguo, probar con lo reciente), no al azar.

## Hallazgos que ayudan
- La tasa de saltos cambia mucho por dispositivo: Android 45.6%, Windows 60%, Xbox 4.7%, iOS ~0%.
- `reason_start` separa mucho: si la reproducción empezó con "siguiente" (`fwdbtn`) se salta el **57%**; si empezó porque terminó la anterior (`trackdone`), solo el **14%**.
- `shuffle` también: con shuffle se salta el **45%**, sin shuffle el **21%**.
  (Cifras calculadas sobre las 426 mil reproducciones de música del historial de Mario.)

## Qué pide el enunciado
Notebook o script con **entrenamiento, métricas de evaluación e inferencia**, consumiendo directo de Oro. Ejemplos de métricas: AUC, precisión/recall,
comparación contra una línea base (predecir siempre "no salta" da 66.6% de exactitud).

## Cómo leer los datos
```python
spark.read.format("delta").load("s3a://lakehouse/gold/ml_skip_features")   # dentro del contenedor (Spark)
```
Desde fuera del contenedor, con `deltalake` (ver el README raíz, sección "Consumir la capa Oro").
