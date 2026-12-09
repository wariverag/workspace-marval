---
name: catalyst-lakehouse-deploy
description: >-
  Validates tests, parity, Linux vendor compatibility (duckdb 1.2.2, pandas 3.1.1, zcatalyst_sdk
  1.5.0), and deployment configs before and after deploying WorkSpace_DIAN_Lakehouse to Zoho
  Catalyst AppSail. Use when the user prepares a deploy, updates dependencies/configs, or troubleshoots
  Linux-only runtime errors after catalyst deploy.
---

# Catalyst Lakehouse Pre-Deploy & Deploy Verification

Checklist determinista para evitar regresiones entre desarrollo local (Windows / Python 3.13 / DuckDB 2.x) y el contenedor AppSail Linux (`python_3_11` / `vendor_linux/`).

---

## Paso 1 — Verificación local obligatoria (costo \$0)

Ejecutar desde la raíz de `WorkSpace_DIAN_Lakehouse`:

```powershell
$env:MARVAL_LAKEHOUSE_MODE = "local"
python -W ignore -m unittest discover -s pruebas -v
```

- **Criterio de salida:** `OK` en toda la suite (37+ pruebas), incluyendo:
  - `TestFase1StratusSdk150YGC` (contrato estricto `zcatalyst_sdk 1.5.0` y GC seguro).
  - `TestFase1ContratosUiYPermisosNoAdmin` (RBAC no-admin, contratos `archivos` / `por_compania` y `auth.py` UTF-8 sin BOM).
  - `TestFase2ConcurrenciaYLocks` (locks en `compactar_gestion`, `eliminar_carga`, `cruce_manual`, `asignar_usuario`).
  - `TestFase3RendimientoYBucketing` (buckets `di_res_mov`, TTL `ds_ver`, batch `detalle_compania`, caché L1 `gzip` + `?async=1`).
  - `TestFase4DuckDbMemoriaCompartida` (raíz DuckDB única `384MB`, `rss_mb`, `dtype="object"` sin `StringDtype`, `parse_epoch`).
  - `TestParidadSqliteReal` (paridad **\$0.00** contra `datos/dian/dian.db`).

*(Opcional si hubo cambios de rendimiento/memoria: correr `python -W ignore scripts\benchmark_lakehouse.py` y confirmar pico `rss_mb < 500 MB`.)*

---

## Paso 2 — Guardrails de compatibilidad `vendor_linux/` (crítico)

El contenedor AppSail usa `vendor_linux/` con **`duckdb 1.2.2`**, **`pandas 3.1.1`** y **`zcatalyst_sdk 1.5.0`**. Antes de desplegar, confirmar que ningún cambio rompió estas 4 invariantes:

1. **Sin `StringDtype ('str')` hacia DuckDB:** toda conversión a `DataFrame` registrada en DuckDB (`con.register(...)`) debe pasar por `core/lakehouse.py::_rows_to_dataframe()`, que fuerza `pd.Series(..., dtype="object")` en columnas `VARCHAR` (`duckdb 1.2.2` falla con `Data type 'str' not recognized` si recibe `StringDtype`).
2. **Contrato Stratus SDK 1.5.0:** usar únicamente `core/catalyst_client.py` (`stratus_put`, `stratus_get`, `stratus_list` con `next_token=`, `stratus_delete_many` en lotes de 100); nunca llamar `put_object` con kwargs heredados de SDK 1.4.
3. **Timestamps mixtos en `di_jobs` / `di_locks`:** parsear siempre con `core/locks_jobs.py::parse_epoch()` (tolera epoch numérico y texto `'YYYY-MM-DD HH:MM:SS'`).
4. **Pruning de `di_res_mov`:** usar siempre `res_mov_bucket(comp)` en `particiones_por_tabla={"di_res_mov": [res_mov_bucket(comp)]}` + `WHERE compania=?`.

---

## Paso 3 — Revisión de archivos de configuración

- `catalyst.json`: confirmar servicio AppSail destino (en `Cartera-pruebas`: `"workspace-dian-dev2"`).
- `app-config.json`: confirmar `"memory": 2048` (o `1024` si ya superó la validación de 1–2 semanas), `"MARVAL_DUCKDB_MEM": "384MB"`, `"MARVAL_DS_VER_TTL": "2"`, `"MARVAL_RES_MOV_BUCKETS": "8"`, `"MARVAL_JOB_STALE_SEC": "300"`.
  - **En Producción:** asegurar `"MARVAL_SCHEMA_PUBLICO": "0"` y un `"FLASK_SECRET_KEY"` único.
- `.catalystignore`: confirmar que excluye `datos/**`, `pruebas/**`, `scripts/**`, `*.db`, `*.md`, `.agents/**` y `Modelo_datos_*.html`.

---

## Paso 4 — Despliegue y smoke test en vivo

```powershell
catalyst deploy --only appsail
```

Validación inmediata tras el deploy:
1. Abrir `GET /api/dian/dev/check_schema` (o **Gestor de datos › Mantenimiento**) → confirmar `tables_ok == 16`, `stratus_ok == true`, `cache_ok == true` y `rss_mb > 0`.
2. Recargar frontend con `Ctrl+F5` y abrir **Dashboard** (`GET /api/dian?async=1` con `Content-Encoding: gzip`).
3. Revisar logs `[PERF]` recientes vía la skill `catalyst-lakehouse-ops` para confirmar respuestas `200 OK` y ausencia de tracebacks.
