#!/usr/bin/env bash
# Crea en MinIO las políticas y usuarios por rol (control de acceso por capa). Se corre desde infra/:
#     bash ../gobernanza/seguridad/setup_minio_access.sh
# Requiere que el contenedor lh_minio esté arriba. Si la imagen de MinIO no trae el cliente `mc`, haz lo mismo en la
# consola web (http://localhost:9011): Identity > Policies > Create Policy (pega cada JSON) e Identity > Users > Create User.
# Las claves de ejemplo se cambian con variables de entorno; NO subas claves reales al repositorio.
set -euo pipefail
ROOT_USER="${MINIO_ACCESS_KEY:-minioadmin}"
ROOT_PASS="${MINIO_SECRET_KEY:-minioadmin123}"
DIR="$(cd "$(dirname "$0")" && pwd)"
MC="docker exec -i lh_minio mc"

$MC alias set local http://localhost:9000 "$ROOT_USER" "$ROOT_PASS" >/dev/null
for p in lakehouse-consumo-oro-lectura lakehouse-interno-plata-oro-lectura lakehouse-pipeline-escritura; do
  docker cp "$DIR/$p.json" lh_minio:/tmp/$p.json
  $MC admin policy create local "$p" "/tmp/$p.json" 2>/dev/null || echo "  (la política $p ya existía)"
done

crear() {  # usuario  clave  política
  $MC admin user add local "$1" "$2" 2>/dev/null || true
  $MC admin policy attach local "$3" --user "$1" 2>/dev/null || true
  echo "  usuario $1 -> $3"
}
crear svc-pipeline   "${PIPELINE_PASS:-cambia-pipeline-123}" lakehouse-pipeline-escritura        # Spark (ingesta + transformación)
crear bi-queso       "${BI_PASS:-cambia-bi-123}"             lakehouse-consumo-oro-lectura       # tablero de BI
crear ml-pablo       "${ML_PASS:-cambia-ml-123}"             lakehouse-consumo-oro-lectura       # modelo de ML
crear interno-equipo "${INTERNO_PASS:-cambia-interno-123}"   lakehouse-interno-plata-oro-lectura # análisis sin IP (Plata, Oro, Ops)
echo "Listo. Bronce (con IP en claro) solo es accesible con svc-pipeline y la cuenta root."
echo "Prueba: un usuario de Oro NO puede leer Bronce:"
$MC alias set bi http://localhost:9000 bi-queso "${BI_PASS:-cambia-bi-123}" >/dev/null
$MC ls bi/lakehouse/gold/ >/dev/null && echo "  bi-queso lee gold/   -> OK"
$MC ls bi/lakehouse/bronze/ >/dev/null 2>&1 && echo "  bi-queso lee bronze/ -> ERROR (no debería)" || echo "  bi-queso lee bronze/ -> Access Denied (correcto)"
