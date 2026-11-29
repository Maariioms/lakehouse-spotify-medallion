"""Capa ORO: tablas pequeñas y listas para consumir. Aquí se conectan el tablero de BI y el modelo de ML.

Todas salen de Plata y se reconstruyen completas en cada corrida (idempotente).

  monthly_summary    -> tendencias de reproducción por mes (KPIs: reproducciones, horas, tasa de saltos).
  top_artists        -> artistas más escuchados (por horas), con su tasa de saltos.
  top_tracks         -> canciones más escuchadas.
  hour_dow_activity  -> cuándo se escucha: día de la semana x hora local.
  platform_summary   -> desde qué dispositivo se escucha.
  ml_skip_features   -> una fila por reproducción, con variables para predecir si la canción se salta (target = skipped).

Solo música (content_type = 'track'): los podcasts son 156 de ~428 mil filas y no tienen artista.
"""
from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import config
from common.utils import get_logger

log = get_logger("gold")


def _guardar(df, key: str) -> int:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(config.GOLD[key])
    return df.sparkSession.read.format("delta").load(config.GOLD[key]).count()


def build_gold(spark: SparkSession) -> dict:
    plays = spark.read.format("delta").load(config.SILVER_PLAYS)
    musica = plays.filter(F.col("content_type") == "track")
    skip_rate = F.round(F.avg(F.col("skipped").cast("int")), 4)
    horas = F.round(F.sum("ms_played") / 3_600_000, 2)
    filas = {}

    filas["monthly_summary"] = _guardar(
        musica.groupBy("user_id", "year", "month").agg(
            F.count("*").alias("plays"),
            F.sum(F.col("is_stream").cast("int")).alias("streams"),
            horas.alias("hours_listened"),
            F.countDistinct("track_uri").alias("unique_tracks"),
            F.countDistinct("artist_name").alias("unique_artists"),
            skip_rate.alias("skip_rate"),
            F.round(F.avg(F.col("shuffle").cast("int")), 4).alias("shuffle_share"),
        ).orderBy("year", "month"), "monthly_summary")

    por_artista = musica.groupBy("user_id", "artist_name").agg(
        F.count("*").alias("plays"),
        F.sum(F.col("is_stream").cast("int")).alias("streams"),
        horas.alias("hours_listened"),
        F.countDistinct("track_uri").alias("unique_tracks"),
        F.min("play_date").alias("first_played"),
        F.max("play_date").alias("last_played"),
        skip_rate.alias("skip_rate"),
    )
    r_artista = Window.partitionBy("user_id").orderBy(F.col("hours_listened").desc(), F.col("plays").desc())
    filas["top_artists"] = _guardar(por_artista.withColumn("rank", F.row_number().over(r_artista)), "top_artists")

    por_cancion = musica.groupBy("user_id", "track_uri", "track_name", "artist_name").agg(
        F.count("*").alias("plays"),
        F.sum(F.col("is_stream").cast("int")).alias("streams"),
        horas.alias("hours_listened"),
        skip_rate.alias("skip_rate"),
    )
    r_cancion = Window.partitionBy("user_id").orderBy(F.col("plays").desc(), F.col("hours_listened").desc())
    filas["top_tracks"] = _guardar(por_cancion.withColumn("rank", F.row_number().over(r_cancion)), "top_tracks")

    filas["hour_dow_activity"] = _guardar(
        musica.groupBy("user_id", "day_of_week", "hour_local").agg(
            F.count("*").alias("plays"), horas.alias("hours_listened"), skip_rate.alias("skip_rate"),
        ).orderBy("day_of_week", "hour_local"), "hour_dow_activity")

    filas["platform_summary"] = _guardar(
        musica.groupBy("user_id", "platform_family").agg(
            F.count("*").alias("plays"), horas.alias("hours_listened"), skip_rate.alias("skip_rate"),
        ).orderBy(F.col("plays").desc()), "platform_summary")

    # --- Variables para ML: qué tan probable es que una canción se salte ---
    # Todo lo "anterior" se calcula solo con lo que pasó ANTES de la reproducción (sin filtrar el futuro al modelo).
    # Se excluyen a propósito ms_played y reason_end: dicen cuánto duró y cómo terminó la reproducción, o sea, el target.
    orden_tiempo = Window.partitionBy("user_id").orderBy("played_at_utc")
    historial_artista = Window.partitionBy("user_id", "artist_name").orderBy("played_at_utc")
    historial_cancion = Window.partitionBy("user_id", "track_uri").orderBy("played_at_utc")
    t = F.unix_timestamp("played_at_utc")
    features = musica.select(
        "play_id", "user_id", "played_at_utc", "year", "month", "day_of_week", "hour_local",
        "platform_family", "country_code", "content_type", "artist_name", "track_uri",
        "reason_start", "shuffle", "offline", "incognito_mode",
        F.row_number().over(historial_artista).alias("_n_artist"),
        F.row_number().over(historial_cancion).alias("_n_track"),
        F.lag("skipped", 1).over(orden_tiempo).alias("prev_skipped"),
        ((t - F.lag(t, 1).over(orden_tiempo)) / 60).alias("minutes_since_prev"),
        F.col("skipped"),
    ).withColumn("artist_plays_before", F.col("_n_artist") - 1) \
     .withColumn("track_plays_before", F.col("_n_track") - 1) \
     .withColumn("target_skipped", F.col("skipped").cast("int")) \
     .drop("_n_artist", "_n_track", "skipped")
    filas["ml_skip_features"] = _guardar(features, "ml_skip_features")

    log.info("Oro: %s", filas)
    return filas
