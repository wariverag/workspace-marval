---
name: lakehouse-nuevo-modulo
description: >-
  Guides the creation of a new WorkSpace business module (such as recaudo, bancos, desistimientos,
  or sobregiros) on top of the reusable Catalyst Lakehouse engine (LakehouseManager, Stratus
  Parquet ZSTD, lightweight Data Store, distributed locks, and L1 gzip caching). Use when the user
  wants to add or migrate another module to the Lakehouse architecture.
---

# Guía Recursiva — Crear un Nuevo Módulo sobre Catalyst Lakehouse

Patrón estándar reutilizable para escalar el WorkSpace Marval sin repetir los problemas de cuota de Data Store, micro-archivos ni memoria que ya se resolvieron en `modulos/dian/`.

---

## Paso 1 — Clasificar las tablas del módulo por capa física

Aplicar esta regla estricta de separación:

| Criterio de la tabla | Capa física | Regla de implementación |
|---|---|---|
| **> 1,000 filas** o crece mes a mes (auxiliares, extractos, movimientos, resultados, histórico de bitácoras) | **Stratus Parquet ZSTD** | Declarar esquema tipado en `modulos/<mod>/schema.py` (`PARQUET_SCHEMAS`) y gestionar con `LakehouseManager("<mod>", PARQUET_SCHEMAS)` |
| **Catálogos** (< 2,000 filas), **overrides puntuales**, **metadatos de cargas/corridas** o **delta vivo de bitácora** | **Catalyst Data Store ligero** | Mantener el módulo con **< 2,500 filas** en Data Store; reutilizar `ws_manifest`, `di_locks`, `di_jobs` y `ws_usuarios` (no duplicarlos) |
| **Borradores antes de publicar** | **Stratus `.json.gz` temporal** | Guardar en `lakehouse/<mod>/_stage/<uuid>.json.gz` y borrar al publicar/descartar (nunca crear tablas `*_stage` en Data Store) |

---

## Paso 2 — Elegir la estrategia de particionamiento Parquet

Elegir exactamente una estrategia por tabla Parquet para mantener **< 40 archivos totales** y evitar micro-archivos:
- **Por `mes` (`AAAA-MM`)**: tablas transaccionales de movimientos (ej. `aux`, extractos, recaudos).
- **Por `compania` / `unidad`**: solo si hay ≤ 20 entidades grandes (ej. `dian`, `res_fact`).
- **Buckets deterministas CRC32 (`b0`..`b7`)**: obligatorio cuando la clave natural puede crecer a 30–200+ entidades (copiar el patrón `res_mov_bucket()` + `replace_*_compania()` de `modulos/dian/schema.py` con lock corto `bucket:<tabla>:{b}`).
- **Partición única `all`**: tablas medianas de ≤ 50,000 filas que se consultan completas o por hash join (`erp`, `prov`, históricos compactados `*_gestion_base`).

---

## Paso 3 — Reutilizar los primitives compartidos de `core/`

1. **Instancia Lakehouse:** crear `LH = LakehouseManager("<modulo>", PARQUET_SCHEMAS)` en `modulos/<mod>/schema.py`. Compartirá automáticamente la raíz única DuckDB (`_DUCK_ROOT` con techo global `MARVAL_DUCKDB_MEM`) y sus cursores aislados por hilo.
2. **Catálogos en Data Store:** cachear con `LH.get_ds_version()` (TTL `MARVAL_DS_VER_TTL=2` s) e invalidar con `LH.bump_ds_version()` tras mutaciones.
3. **Concurrencia:** proteger toda escritura multi-paso (publicar, eliminar carga, procesar, compactar, actualizar bucket) con `core/locks_jobs.py::with_lock(...)` y ejecutar procesos > 5 s con `lanzar_job_async(...)`.
4. **Bitácoras de gestión (patrón híbrido):** guardar histórico compactado en `<mod>_gestion_base` (Parquet `all`) + notas nuevas en Data Store `<mod>_gestion`, con endpoint de compactación bajo lock distribuido.
5. **Endpoints pesados (tablero):** replicar el patrón L1 `gzip` + *single-flight* + `?async=1` (espera 20 s → `202`) de `routes/dian_bp.py::di_tablero()`, indexado por `LH.firma_estado()`.
6. **Compatibilidad Linux `vendor_linux/`:**
   - Usar siempre `LH.write_partition()` / `write_parquet_zstd()` (ya garantiza `dtype="object"` para `duckdb 1.2.2` + `pandas 3.1.1`).
   - Liberar DataFrames grandes con `del df` + `gc.collect()` y `archivos.clear()` en `finally`.

---

## Paso 4 — Integración en portal, RBAC y documentación

1. **Permisos RBAC:** registrar los nodos del módulo en `config/auth.py::ARBOL` (en UTF-8 sin BOM) con acciones granulares (`ver`, `cargar`, `publicar`, `editar`, `descargar`, `eliminar`) y usar `@auth.requiere(...)` en el blueprint `routes/<mod>_bp.py`.
2. **Verificación de esquema:** incluir las tablas ligeras del nuevo módulo en `REQUIRED_DATASTORE_SCHEMA` o en un endpoint equivalente a `/check_schema`.
3. **Documentación espejo:** actualizar `README.md` y crear `MODELO_DATOS_LAKEHOUSE_<MOD>.md` tomando como referencia [MODELO_DATOS_LAKEHOUSE_DIAN.md](../../../MODELO_DATOS_LAKEHOUSE_DIAN.md) y [DICCIONARIO_DATOS_Y_KPIS_DIAN.md](../../../DICCIONARIO_DATOS_Y_KPIS_DIAN.md).

---

## Paso 5 — Pruebas mínimas obligatorias antes de desplegar

Agregar `pruebas/test_<mod>_lakehouse.py` en modo `MARVAL_LAKEHOUSE_MODE="local"` validando:
1. Flujo E2E (importar → publicar → procesar → consultar → eliminar carga).
2. Concurrencia / locks (dos escrituras simultáneas sobre el mismo recurso no duplican ni corrompen datos).
3. Permisos RBAC con usuarios **no-admin** (confirmar `200` en permitidos y `403` en denegados).
4. Si existe versión SQLite previa, prueba de paridad numérica **\$0.00**.
