"""Esquema explícito del historial extendido de Spotify (los 23 campos del JSON crudo).

Se declara el esquema en vez de inferirlo para que un cambio en el formato de Spotify falle de forma visible
(modo FAILFAST) y no se cuele como columnas nulas.
"""
from pyspark.sql.types import BooleanType, DoubleType, LongType, StringType, StructField, StructType

RAW_SCHEMA = StructType([
    StructField("ts", StringType()),                                  # ISO 8601 en UTC, ej. 2019-07-07T03:03:45Z
    StructField("platform", StringType()),
    StructField("ms_played", LongType()),
    StructField("conn_country", StringType()),
    StructField("ip_addr", StringType()),                             # PII
    StructField("master_metadata_track_name", StringType()),
    StructField("master_metadata_album_artist_name", StringType()),
    StructField("master_metadata_album_album_name", StringType()),
    StructField("spotify_track_uri", StringType()),
    StructField("episode_name", StringType()),
    StructField("episode_show_name", StringType()),
    StructField("spotify_episode_uri", StringType()),
    StructField("audiobook_title", StringType()),
    StructField("audiobook_uri", StringType()),
    StructField("audiobook_chapter_uri", StringType()),
    StructField("audiobook_chapter_title", StringType()),
    StructField("reason_start", StringType()),
    StructField("reason_end", StringType()),
    StructField("shuffle", BooleanType()),
    StructField("skipped", BooleanType()),
    StructField("offline", BooleanType()),
    StructField("offline_timestamp", DoubleType()),
    StructField("incognito_mode", BooleanType()),
])
