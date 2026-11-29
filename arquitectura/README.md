# Arquitectura (Arquitecto de Datos / Líder): Mau

Aquí viven el **diagrama de arquitectura** y las decisiones de diseño. La infraestructura (Docker) está en [`../infra/`](../infra/).

## Qué ya existe
- Un borrador del diagrama en Mermaid dentro del [README raíz](../README.md#arquitectura) (almacenamiento, capas, cómputo, consumo y operación). Se puede pulir o rehacer aquí en una imagen (draw.io, Excalidraw) para el entregable.
- La infraestructura local lista: MinIO + Spark 3.5 con Delta Lake 3.1 (`infra/docker-compose.yml`).
- La tabla de componentes del lakehouse (almacenamiento, formato de archivo, formato de tabla, motor de almacenamiento y motor de cómputo) en el README raíz.

## Qué pide el enunciado de este rol
Diagrama de arquitectura que especifique: **MinIO o Cloud**, las **capas del medallion**, los **motores** y el **consumo**. Falta:
- [ ] Diagrama final en imagen (con BI, ML, orquestación y catálogo).
- [ ] Decidir y documentar el **catálogo de datos** (es el único componente de lakehouse que falta definir).
- [ ] Crear el repositorio en GitHub, dar acceso al equipo y gestionar las ramas y los PR.
- [ ] Revisar que el README raíz permita replicar el entorno desde cero (ya se probó con el pipeline completo).

## Decisiones que ya están tomadas (y por qué)
| Decisión | Razón |
|---|---|
| **Delta Lake** (no Iceberg) | Es uno de los dos formatos que permite el enunciado y se integra directo con Spark. |
| **MinIO** local por Docker | Presupuesto $0; API compatible con S3. Imagen: espejo de la comunidad (ver README raíz). |
| **Spark local** en un contenedor | ~430 mil filas no justifican un clúster. |
| **Tabla desnormalizada** en Oro | Tablas pequeñas y listas para BI y ML. |
| La IP **solo en Bronce**, hash en Plata | Privacidad (minimización y seudonimización). |
