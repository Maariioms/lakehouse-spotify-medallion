"""Exporta las tablas de la capa Oro a CSV para el tablero de Power BI.

Lee las tablas Delta directamente del lake en MinIO (sin Spark) con la librería `deltalake`
y escribe un CSV por tabla en bi/data/ (carpeta ignorada por git: los datos no se suben).

Uso, con el lake levantado (docker compose up -d en infra/):

    pip install deltalake pandas
    python bi/export_gold.py

Opciones:
    --endpoint http://localhost:9010   endpoint S3 de MinIO visto desde tu máquina
    --salida bi/data                   carpeta de salida
"""
import argparse
import os
import sys
import warnings

warnings.filterwarnings("ignore", category=DeprecationWarning)  # aviso de deltalake 1.x sobre el motor de to_pandas

import pandas as pd
from deltalake import DeltaTable

# Solo las tablas que consume el tablero (ml_skip_features es para el modelo, no para BI)
TABLAS = ["monthly_summary", "top_artists", "top_tracks", "hour_dow_activity", "platform_summary"]

# Cifras de referencia de bi/README.md para comprobar que la exportación cuadra
REFERENCIA = {"user_id": "mario", "plays": 426_187, "hours": 13_970.7, "top_artist": "Bad Bunny"}


def leer(tabla: str, lake: str, storage: dict) -> pd.DataFrame:
    ruta = f"{lake.rstrip('/')}/gold/{tabla}"
    return DeltaTable(ruta, storage_options=storage or None).to_pandas()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--endpoint", default=os.environ.get("MINIO_ENDPOINT_HOST", "http://localhost:9010"))
    ap.add_argument("--access-key", default=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"))
    ap.add_argument("--secret-key", default=os.environ.get("MINIO_SECRET_KEY", "minioadmin123"))
    ap.add_argument("--lake", default="s3://lakehouse", help="raíz del lake (s3://bucket o una ruta local)")
    ap.add_argument("--salida", default=os.path.join(os.path.dirname(__file__), "data"))
    args = ap.parse_args()

    storage = {}
    if args.lake.startswith("s3://"):
        storage = {
            "AWS_ENDPOINT_URL": args.endpoint,
            "AWS_ACCESS_KEY_ID": args.access_key,
            "AWS_SECRET_ACCESS_KEY": args.secret_key,
            "AWS_ALLOW_HTTP": "true",
            "AWS_REGION": "us-east-1",
        }

    os.makedirs(args.salida, exist_ok=True)
    datos = {}
    for tabla in TABLAS:
        try:
            df = leer(tabla, args.lake, storage)
        except Exception as e:  # tabla faltante o MinIO apagado: se reporta y se sigue con las demás
            print(f"ERROR {tabla}: {e}", file=sys.stderr)
            continue
        # Mes como fecha (primer día) para que Power BI lo trate como eje de tiempo
        if {"year", "month"} <= set(df.columns):
            df.insert(0, "month_date", pd.to_datetime(dict(year=df["year"], month=df["month"], day=1)))
        destino = os.path.join(args.salida, f"{tabla}.csv")
        df.to_csv(destino, index=False, encoding="utf-8-sig")  # utf-8-sig: Power BI respeta los acentos
        datos[tabla] = df
        print(f"{tabla:<20} {len(df):>8,} filas -> {destino}")

    # Resumen por usuario (el lake puede tener varios historiales) y validación del usuario de referencia
    if "monthly_summary" in datos and "top_artists" in datos:
        m, a = datos["monthly_summary"], datos["top_artists"]
        print("\nResumen por usuario:")
        for usuario in sorted(m["user_id"].unique()):
            mu, au = m[m["user_id"] == usuario], a[a["user_id"] == usuario]
            top = au.sort_values("rank").iloc[0]["artist_name"] if len(au) else "-"
            print(f"  {usuario:<10} {int(mu['plays'].sum()):>9,} reproducciones | "
                  f"{mu['hours_listened'].sum():>9,.1f} horas | top: {top}")
        ref = m[m["user_id"] == REFERENCIA["user_id"]]
        if len(ref):
            ok = int(ref["plays"].sum()) == REFERENCIA["plays"]
            print(f"\nValidación ({REFERENCIA['user_id']}): {'OK' if ok else 'NO CUADRA'} "
                  f"contra bi/README.md ({REFERENCIA['plays']:,} reproducciones)")

    return 0 if len(datos) == len(TABLAS) else 1


if __name__ == "__main__":
    sys.exit(main())
