"""Reporte de Calidad y Linaje generado desde el propio lake (evidencia de la última corrida).

Lee ops.quality_checks, ops.pipeline_runs, ops.ingestion_errors, silver.spotify_plays_rejected, ops.data_catalog y
el historial de Delta de cada tabla, y escribe  gobernanza/reporte/reporte_ultima_corrida.md.

Se ejecuta solo al final de la etapa "catalog" del pipeline, o a mano dentro del contenedor:
    python -m gobernanza.report
"""
import os
from datetime import datetime

from common import config
from gobernanza import catalog

DESTINO = os.path.join(catalog.AQUI, "reporte", "reporte_ultima_corrida.md")


def _tabla(encabezados, filas) -> list:
    out = ["| " + " | ".join(encabezados) + " |", "|" + "---|" * len(encabezados)]
    out += ["| " + " | ".join("" if v is None else str(v).replace("|", "/") for v in f) + " |" for f in filas]
    return out


def build_report(spark, run_id: str = None, destino: str = DESTINO) -> str:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    rd = lambda p: spark.read.format("delta").load(p)
    existe = lambda p: DeltaTable.isDeltaTable(spark, p)
    md = ["# Reporte de calidad y linaje: última corrida", "",
          f"> Generado automáticamente por `gobernanza/report.py` el {datetime.now():%Y-%m-%d %H:%M}. "
          "Documentación estática: [catálogo](../catalogo.md) · [linaje](../linaje.md) · [privacidad](../privacidad.md).", ""]

    # --- Pruebas de calidad ---
    if existe(config.OPS_QUALITY):
        q = rd(config.OPS_QUALITY)
        run_id = run_id or q.orderBy(F.desc("checked_at")).first()["run_id"]
        filas = q.filter(F.col("run_id") == run_id).orderBy("checked_at").collect()
        ok = sum(r["passed"] for r in filas)
        md += [f"## 1. Pruebas de calidad (run `{run_id}`): {ok} de {len(filas)} pasaron", ""]
        por_capa = {}
        for r in filas:
            por_capa.setdefault(r["layer"], [0, 0])
            por_capa[r["layer"]][0] += r["passed"]
            por_capa[r["layer"]][1] += 1
        md += _tabla(["Capa", "Pasaron", "Total"], [(k, v[0], v[1]) for k, v in por_capa.items()]) + [""]
        md += _tabla(["Capa", "Prueba", "Resultado", "Observado", "Esperado"],
                     [(r["layer"], f"`{r['check_name']}`", "OK" if r["passed"] else "**FALLA**", r["observed"], r["expected"])
                      for r in filas]) + [""]
        corridas = q.groupBy("run_id").agg(F.min("checked_at").alias("cuando"), F.count("*").alias("pruebas"),
                                           F.sum(F.col("passed").cast("int")).alias("ok")) \
            .orderBy(F.desc("cuando")).limit(10).collect()
        md += ["Historial de corridas de calidad (las 10 más recientes):", ""]
        md += _tabla(["run_id", "Cuándo (UTC)", "Pruebas", "Pasaron"],
                     [(r["run_id"], str(r["cuando"])[:19], r["pruebas"], r["ok"]) for r in corridas]) + [""]

    # --- Volumen y conciliación por capa ---
    md += ["## 2. Volumen por tabla y versión de Delta", ""]
    filas = []
    for t in catalog.CATALOGO:
        if not existe(t["ruta"]):
            filas.append((f"`{t['nombre']}`", t["capa"], "(no existe aún)", "", ""))
            continue
        h = DeltaTable.forPath(spark, t["ruta"]).history(1).collect()[0]
        filas.append((f"`{t['nombre']}`", t["capa"], rd(t["ruta"]).count(), h["version"], h["operation"]))
    md += _tabla(["Tabla", "Capa", "Filas", "Versión Delta", "Última operación"], filas) + [""]

    if existe(config.SILVER_REJECTED):
        rej = rd(config.SILVER_REJECTED).groupBy("reject_reason").count().orderBy(F.desc("count")).collect()
        md += ["## 3. Filas rechazadas en Plata (cuarentena, nada se borra en silencio)", ""]
        md += _tabla(["Motivo", "Filas"], [(r[0], r[1]) for r in rej] or [("(ninguna)", 0)]) + [""]

    md += ["## 4. Errores de ingesta", ""]
    if existe(config.OPS_ERRORS):
        err = rd(config.OPS_ERRORS).orderBy(F.desc("logged_at")).limit(20).collect()
        md += _tabla(["Archivo", "Error", "Cuándo"], [(r["source_file"], r["error"][:120], str(r["logged_at"])[:19]) for r in err]) + [""]
    else:
        md += ["Ningún archivo ha fallado (la tabla `ops.ingestion_errors` no se ha creado).", ""]

    if existe(config.OPS_RUNS):
        runs = rd(config.OPS_RUNS).orderBy(F.desc("started_at")).limit(12).collect()
        md += ["## 5. Bitácora del pipeline (últimas etapas)", ""]
        md += _tabla(["run_id", "Etapa", "Estado", "Inicio (UTC)", "Filas"],
                     [(r["run_id"], r["stage"], r["status"], str(r["started_at"])[:19], r["rows_out"]) for r in runs]) + [""]

    # --- Linaje ---
    md += ["## 6. Linaje (tabla `ops.data_lineage`)", ""]
    md += _tabla(["Origen", "Destino", "Transformación", "Script"], catalog.linaje()) + [""]

    # --- Catálogo: clasificación PII y columnas sin documentar ---
    if existe(catalog.OPS_CATALOG):
        c = rd(catalog.OPS_CATALOG)
        pii = c.groupBy("layer", "pii_level").count().orderBy("layer", "pii_level").collect()
        md += ["## 7. Clasificación de datos personales por capa (tabla `ops.data_catalog`)", ""]
        md += _tabla(["Capa", "Nivel PII", "Columnas"], [(r[0], r[1], r[2]) for r in pii]) + [""]
        sin = c.filter(~F.col("documented")).select("table_name", "column_name").collect()
        md += ["Columnas que existen en el lake pero NO están documentadas: " +
               (", ".join(f"`{r[0]}.{r[1]}`" for r in sin) if sin else "**ninguna**"), ""]

    os.makedirs(os.path.dirname(destino), exist_ok=True)
    with open(destino, "w", encoding="utf-8") as f:
        f.write("\n".join(md))
    return destino


if __name__ == "__main__":
    from common.spark_session import get_spark
    s = get_spark("reporte-gobernanza")
    try:
        print("reporte escrito en", build_report(s))
    finally:
        s.stop()
