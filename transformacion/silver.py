"""Capa PLATA: dato limpio, tipado, deduplicado y sin información personal directa.

Se reconstruye completa desde Bronce en cada corrida (Plata es derivada, así que es idempotente) y Delta conserva
las versiones anteriores (time travel). Nada se descarta en silencio: cada fila que no pasa va a
silver.spotify_plays_rejected con su motivo, y se cumple  Bronce = Plata + Rechazadas.

Reglas de limpieza (salen del perfilado de los datos):
  - ts_invalido        : la fecha no se puede interpretar.
  - ms_played_invalido : milisegundos reproducidos nulos o negativos.
  - sin_contenido      : no trae ni canción, ni episodio, ni capítulo de audiolibro.
  - duplicado          : misma reproducción repetida (mismo usuario, momento, contenido, plataforma y duración).
Transformaciones:
  - ts (UTC) -> played_at_utc y played_at_local (America/Mexico_City, con el horario de verano histórico).
  - platform viene sucia ("Android OS 12 API 31 (samsung...)") -> platform_family.
  - ip_addr se reemplaza por ip_hash (SHA-256 con sal): se puede contar IPs distintas, no leerlas.
  - conn_country 'ZZ' (desconocido) -> 'Desconocido'.
  - is_stream = reproducida 30 s o más (la regla con la que Spotify cuenta un stream).
"""
from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import config
from common.utils import get_logger

log = get_logger("silver")


def platform_family(col):
    p = F.lower(col)
    return (
        F.when(p.contains("xbox"), "Xbox")
        .when(p.contains("windows_tv") | p.contains("partner"), "TV / Partner")
        .when(p.contains("web_player") | p.contains("webplayer"), "Web")
        .when(p.contains("android"), "Android")
        .when(p.contains("ios") | p.contains("iphone") | p.contains("ipad"), "iOS")
        .when(p.contains("windows"), "Windows")
        .when(p.contains("cast"), "Cast")
        .when(p.contains("osx") | p.contains("os x") | p.contains("mac"), "macOS")
        .when(p.contains("linux"), "Linux")
        .otherwise("Otro")
    )


def build_silver(spark: SparkSession) -> int:
    """Construye silver.spotify_plays y silver.spotify_plays_rejected. Devuelve las filas de Plata."""
    bronze = spark.read.format("delta").load(config.BRONZE_STREAMING)

    content_id = F.coalesce("spotify_track_uri", "spotify_episode_uri", "audiobook_chapter_uri")
    played_utc = F.to_timestamp("ts")

    base = (
        bronze
        .withColumn("content_id", content_id)
        .withColumn("played_at_utc", played_utc)
        .withColumn("play_id", F.sha2(F.concat_ws("|", F.col("_user_id"), F.col("ts"), F.col("content_id"),
                                                   F.col("platform"), F.col("ms_played").cast("string")), 256))
        .withColumn("reject_reason",
                    F.when(F.col("played_at_utc").isNull(), "ts_invalido")
                    .when(F.col("ms_played").isNull() | (F.col("ms_played") < 0), "ms_played_invalido")
                    .when(F.col("content_id").isNull(), "sin_contenido"))
    )

    # Duplicados: entre las filas válidas con el mismo play_id se conserva la primera que se ingirió
    ventana = Window.partitionBy("play_id").orderBy("_ingested_at", "_source_file")
    marcado = (
        base.withColumn("_rn", F.when(F.col("reject_reason").isNull(), F.row_number().over(ventana)))
        .withColumn("reject_reason", F.when(F.col("_rn") > 1, "duplicado").otherwise(F.col("reject_reason")))
    )

    rechazadas = marcado.filter(F.col("reject_reason").isNotNull()).select(
        "play_id", F.col("_user_id").alias("user_id"), "ts", "ms_played", "content_id",
        "reject_reason", "_source_file", "_ingested_at")
    rechazadas.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(config.SILVER_REJECTED)

    local = F.from_utc_timestamp("played_at_utc", config.TIMEZONE)
    silver = (
        marcado.filter(F.col("reject_reason").isNull())
        .select(
            "play_id",
            F.col("_user_id").alias("user_id"),
            "played_at_utc",
            local.alias("played_at_local"),
            F.to_date(local).alias("play_date"),
            F.year(local).alias("year"),
            F.month(local).alias("month"),
            ((F.dayofweek(local) + 5) % 7 + 1).alias("day_of_week"),  # 1 = lunes ... 7 = domingo (dayofweek de Spark: 1 = domingo)
            F.hour(local).alias("hour_local"),
            "ms_played",
            F.round(F.col("ms_played") / 60000, 2).alias("minutes_played"),
            (F.col("ms_played") >= config.STREAM_MIN_MS).alias("is_stream"),
            F.when(F.col("spotify_track_uri").isNotNull(), "track")
            .when(F.col("spotify_episode_uri").isNotNull(), "episode")
            .otherwise("audiobook").alias("content_type"),
            F.col("master_metadata_track_name").alias("track_name"),
            F.col("master_metadata_album_artist_name").alias("artist_name"),
            F.col("master_metadata_album_album_name").alias("album_name"),
            F.col("spotify_track_uri").alias("track_uri"),
            F.col("episode_name"),
            F.col("episode_show_name").alias("show_name"),
            F.col("platform").alias("platform_raw"),
            platform_family(F.col("platform")).alias("platform_family"),
            F.when(F.col("conn_country") == "ZZ", "Desconocido").otherwise(F.col("conn_country")).alias("country_code"),
            F.sha2(F.concat(F.col("ip_addr"), F.lit(config.IP_SALT)), 256).alias("ip_hash"),   # la IP en claro NO pasa a Plata
            "reason_start", "reason_end",
            F.coalesce("shuffle", F.lit(False)).alias("shuffle"),
            F.coalesce("skipped", F.lit(False)).alias("skipped"),
            F.coalesce("offline", F.lit(False)).alias("offline"),
            F.coalesce("incognito_mode", F.lit(False)).alias("incognito_mode"),
            F.col("_source_type").alias("source_type"),
            F.col("_source_file").alias("source_file"),
            F.col("_ingested_at").alias("ingested_at"),
        )
    )
    silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("year").save(config.SILVER_PLAYS)

    n_silver = spark.read.format("delta").load(config.SILVER_PLAYS).count()
    n_rej = spark.read.format("delta").load(config.SILVER_REJECTED).count()
    n_bronze = bronze.count()
    log.info("Bronce %d = Plata %d + rechazadas %d", n_bronze, n_silver, n_rej)
    if n_bronze != n_silver + n_rej:
        raise RuntimeError(f"Se perdieron filas entre Bronce y Plata: {n_bronze} != {n_silver} + {n_rej}")
    motivos = spark.read.format("delta").load(config.SILVER_REJECTED).groupBy("reject_reason").count().collect()
    log.info("rechazadas por motivo: %s", {r["reject_reason"]: r["count"] for r in motivos})
    return n_silver
