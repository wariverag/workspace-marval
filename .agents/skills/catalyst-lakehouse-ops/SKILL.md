---
name: catalyst-lakehouse-ops
description: >-
  Audits and operates a live Zoho Catalyst Lakehouse environment (AppSail logs [PERF], rss_mb,
  ws_manifest, di_jobs, di_locks, Stratus Parquet objects, and maintenance routines). Use when the
  user asks to inspect live Catalyst health, diagnose stuck jobs or errors, evaluate downsizing
  AppSail RAM (2048 MB to 1024 MB), run GC/compaction, or audit legacy resources before cleanup.
---

# Catalyst Lakehouse Live Operations & Diagnostics

Runbook para inspeccionar, diagnosticar y mantener `WorkSpace_DIAN_Lakehouse` (u otros módulos sobre `LakehouseManager`) en Zoho Catalyst usando las herramientas MCP `ZohoMCP` (`CatalystbyZoho_*`).

## Identificadores de referencia (`Cartera-pruebas` · `Development`)
- **Catalyst-org:** `942366627` (`Marval S.A.`)
- **Environment:** `Development`
- **Project ID:** `131183000000087004` (`Cartera-pruebas`)
- **AppSail activo:** `workspace-dian-dev2` (`appComputeId`: `131183000000536406`)
- **Stratus bucket:** `dian-archivos-dev` · prefijo activo: `lakehouse/dian/`
- **Cache segment:** `dian_cache`

*(Si el usuario opera otro proyecto Catalyst, consultar primero `CatalystbyZoho_List_All_Organizations`, `CatalystbyZoho_List_All_Projects` y `CatalystbyZoho_List_All_AppSail`.)*

---

## Procedimiento 1 — Auditoría de salud en solo lectura (5 llamadas en paralelo)

1. **Estado de jobs recientes (`di_jobs`):**
   - Tool: `CatalystbyZoho_Execute_Query`
   - SQL: `SELECT job_id, tipo, estado, progreso, resultado_json, error, updated_at FROM di_jobs ORDER BY ROWID DESC LIMIT 10`
   - Verificar si algún job quedó en `Error` (revisar `error` exacto) o en `En proceso` con `updated_at` antiguo (> `MARVAL_JOB_STALE_SEC=300` s).
2. **Locks activos o expirados (`di_locks`):**
   - SQL: `SELECT recurso_key, owner_job_id, expires_at FROM di_locks LIMIT 30`
3. **Manifiesto Parquet (`ws_manifest`):**
   - SQL: `SELECT tabla, particion, version, row_count, object_key, updated_at FROM ws_manifest ORDER BY tabla, particion LIMIT 200`
   - Confirmar:
     - `di_res_mov` particionado únicamente en buckets `b0`..`b7` (máx. `MARVAL_RES_MOV_BUCKETS=8`).
     - Filas `__seq__` presentes (`di_aux_id`, `di_dian_id`, `di_erp_id`).
     - Nombres de objeto con epoch embebido (`v<ver>_<epoch>_<hex>.parquet`).
4. **Objetos en Stratus (`lakehouse/dian/`):**
   - Tool: `CatalystbyZoho_Get_All_Objects` con `bucket_name="dian-archivos-dev"`, `prefix="lakehouse/dian/"`, `folder_listing=false`.
   - Confirmar coincidencia 1:1 con `ws_manifest` (si sobran `.parquet` viejos > 15 min, recomendar GC Stratus).
5. **Logs `[PERF]` y RAM real (`rss_mb`):**
   - Tool: `CatalystbyZoho_Get_Logs` con `resource_list="131183000000536406"`, `logType="application"`, `lastMins=60`, `timezone="America/Bogota"`.
   - Extraer tiempos por endpoint, conteo `remotas=`, y rango/pico de `rss_mb`.

---

## Procedimiento 2 — Evaluación de recorte RAM AppSail (`2048 MB` → `1024 MB`)

Evaluar tras 1–2 semanas de operación real revisando los logs `[PERF]` y `GET /api/dian/dm/mantenimiento`:
- **Criterio GO:** pico sostenido de `rss_mb < 700 MB` bajo conciliación de la compañía más grande (`890205645`) + usuarios concurrentes en tablero/reportes, sin reinicios OOM (`exit 137`).
- **Ajuste recomendado al bajar:** `"memory": 1024` y opcionalmente `"MARVAL_DUCKDB_MEM": "256MB"` en `app-config.json`.
- Ver detalles completos en [ESQUEMA_LAKEHOUSE_CATALYST.md](../../../ESQUEMA_LAKEHOUSE_CATALYST.md).

---

## Procedimiento 3 — Rutinas de mantenimiento seguro (sin operaciones destructivas directas)

Indicar al usuario (o verificar tras su ejecución desde **Control › Gestor de datos › Mantenimiento**):
- **Probar Stratus:** `POST /api/dian/dm/mantenimiento/stratus-test` (`PUT → GET → DELETE`).
- **Compactar gestión:** `POST /api/dian/dm/mantenimiento/compactar-gestion` (cuando `SELECT COUNT(ROWID) FROM di_gestion` supere ~500 filas; fusiona hacia `di_gestion_base.parquet` bajo lock `compactar:di_gestion`).
- **GC Parquet obsoletos:** `POST /api/dian/dm/mantenimiento/gc-stratus` (solo borra `.parquet` fuera de `ws_manifest` con antigüedad confirmada ≥ 15 min).
- **Limpiar caché L1/L2:** `POST /api/dian/dm/mantenimiento/cache/limpiar`.

---

## Procedimiento 4 — Auditoría de limpieza de recursos legacy (solo si el usuario lo aprueba)

> Nunca ejecutar `Delete_Table` ni `Delete_Objects` sin confirmación explícita del usuario.

1. Listar tablas con `CatalystbyZoho_List_All_Tables` y compararlas contra `REQUIRED_DATASTORE_SCHEMA` (16 tablas) en `modulos/dian/schema.py`.
2. Si se aprueba eliminar tablas legacy de Data Store, borrar **siempre hijas antes que padres** (por FKs heredadas hacia `di_aux`):
   - Primero: `di_manual`, `di_usu_manual`, `di_res_mov`, `di_res_fact`, `di_estado_compania`, `di_kpi_resumen`, `di_periodos_activos`.
   - Después: `di_aux`, `di_dian`, `di_erp`, `di_prov`.
3. En Stratus, nunca usar borrado por prefijo sobre `lakehouse/`; limitar cualquier limpieza explícitamente a claves verificadas en carpetas legacy (`uploads/`, `cache/`).
4. **Validación final:** re-consultar `List_All_Tables` (16 tablas exactas) y `Get_All_Objects` en `lakehouse/dian/` (particiones intactas).
