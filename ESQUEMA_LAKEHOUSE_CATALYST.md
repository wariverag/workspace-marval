# Esquema y Guía de Despliegue — Catalyst Lakehouse (`WorkSpace_DIAN_Lakehouse`)

Esta guía documenta la configuración exacta en **Zoho Catalyst (proyecto `Cartera-pruebas`, entorno `Development` o `Production`)** para operar la versión **Catalyst Lakehouse** en coexistencia segura con el servicio existente (`workspace-dian`), sin tocar sus datos actuales.

---

## 1. Arquitectura 100% Zoho Catalyst

| Capa Catalyst | Recurso | Qué almacena | Volumen esperado |
|---|---|---|---|
| **Catalyst Stratus** | Bucket `dian-archivos-dev` · prefijo `lakehouse/dian/` | 6 tablas pesadas (`di_aux`, `di_dian`, `di_erp`, `di_prov`, `di_res_fact`, `di_res_mov`) + histórico `di_gestion_base` en formato **Parquet ZSTD inmutable** + archivos originales y staging `.json.gz` | **~6.1 MB** en 35 archivos (vs 61.56 MB en SQLite · **−90.1 %**) |
| **Catalyst AppSail** | Servicio `workspace-dian-dev2` (`python_3_11`, `2048 MB RAM`, **Disco ≥ 1 GB**) | Flask + Waitress (`1 proc × 8 threads`) + **DuckDB raíz compartida** (`memory_limit=384MB` global, `threads=2`, cursores aislados por hilo vía `root.cursor()`) + caché L1 `gzip` + single-flight en `/api/dian` | `/tmp` < 100 MB incluso con 5 módulos; RAM operativa típica 300–520 MB |
| **Catalyst Data Store** | 3 tablas nuevas + 13 tablas ligeras reutilizadas | Catálogos, metadatos de cargas/corridas, manifiesto de particiones (`ws_manifest`), locks/jobs y delta vivo de `di_gestion` | **< 2.500 filas totales** (cumple holgadamente el límite de 25.000 filas de Development) |
| **Catalyst Cache** | Segmento `dian_cache` | Solo 2 llaves de versión (`lh:dian:ver` y `lh:dian:ds_ver`, con caché TTL local de 2 s) | 2 llaves (< 1 KB; ≤ 2 `cache_get` por ventana TTL) |

### Estrategia de particionamiento Parquet en Stratus
- `di_aux`: particionado por **`mes`** (`2026-01`, `2026-02`, … — evita micro-archivos; ~9–12 archivos/año).
- `di_dian` y `di_res_fact`: particionados por **`compania`** (unidad / NIT de matriz).
- `di_res_mov`: particionado en **8 buckets deterministas (`b0`..`b7`)** mediante CRC32 de la unidad (`MARVAL_RES_MOV_BUCKETS=8`), con lock corto por bucket (`bucket:di_res_mov:{b}`) al escribir. Evita la proliferación de decenas de micro-archivos al escalar a 100+ compañías mientras conserva pruning exacto por compañía (`WHERE compania=?`).
- `di_erp`, `di_prov`, `di_gestion_base`: partición única **`all`** (1 archivo ZSTD de ~0.1–1.6 MB).

---

## 2. Tablas Nuevas a Crear en Catalyst Data Store (3 tablas)

Cree únicamente estas **3 tablas ligeras** en **Catalyst Console › Cloud Scale › Data Store** (no tienen Foreign Keys hacia `di_aux.ROWID`, porque `di_aux` vive en Stratus Parquet):

### Tabla 1: `ws_manifest` (Punteros atómicos del Lakehouse para todos los módulos del WorkSpace)
| Columna | Tipo Catalyst | Longitud | Obligatoria | Índice / Único | Descripción |
|---|---|---:|:---:|:---:|---|
| `key_part` | `Var Char` | `255` | Sí | **Unique + Index** | Llave compuesta `<modulo>|<tabla>|<particion>` (ej. `dian|di_aux|2026-01`, `dian|di_res_mov|b5`) |
| `modulo` | `Var Char` | `60` | Sí | Index | Módulo del portal (`dian`, `recaudo`, `bancos`, etc.) |
| `tabla` | `Var Char` | `80` | Sí | Index | Nombre de tabla lógica o `__seq__` (secuencias de IDs) |
| `particion` | `Var Char` | `120` | Sí | — | Valor de partición (`2026-01`, `890205645`, `b0`..`b7`, `all`) |
| `object_key` | `Var Char` | `255` | No | — | Ruta del `.parquet` inmutable en Stratus (`v<ver>_<epoch>_<hex>.parquet`) |
| `version` | `BigInt` | — | Sí | — | Versión monotónica de la partición (o contador de secuencia) |
| `row_count` | `BigInt` | — | No | — | Cantidad de filas de la partición |
| `meta_json` | `Text` | — | No | — | Metadatos opcionales JSON |
| `updated_at` | `Var Char` | `40` | No | — | Marca de tiempo `YYYY-MM-DD HH:MM:SS` |

### Tabla 2: `lh_manual` (Cruces manuales factura ↔ movimiento sin FK a Data Store)
| Columna | Tipo Catalyst | Longitud | Obligatoria | Índice / Único | Descripción |
|---|---|---:|:---:|:---:|---|
| `aux_id` | `BigInt` | — | Sí | **Unique + Index** | ID entero estable del movimiento en `di_aux` (Parquet) |
| `compania` | `Var Char` | `40` | Sí | Index | Unidad de conciliación (NIT matriz) |
| `factura` | `Var Char` | `80` | Sí | Index | Número de factura DIAN o proveedor |
| `usuario` | `Var Char` | `120` | No | — | Usuario que registró el cruce |
| `creado_en` | `Var Char` | `40` | No | — | Fecha/hora de creación |
| `observacion` | `Text` | — | No | — | Observación del usuario |
| `factor` | `Double` | — | No | — | Factor proporcional (0 si aplica 100%) |

### Tabla 3: `lh_usu_manual` (Reasignaciones manuales de usuario por movimiento)
| Columna | Tipo Catalyst | Longitud | Obligatoria | Índice / Único | Descripción |
|---|---|---:|:---:|:---:|---|
| `aux_id` | `BigInt` | — | Sí | **Unique + Index** | ID entero estable del movimiento en `di_aux` (Parquet) |
| `usuario` | `Var Char` | `80` | Sí | Index | Clave de usuario en mayúsculas |
| `asignado_por` | `Var Char` | `120` | No | — | Usuario que hizo la reasignación |
| `asignado_en` | `Var Char` | `40` | No | — | Fecha/hora de asignación |

---

## 3. Tablas Ligeras Reutilizadas del Proyecto `Cartera-pruebas` (13 tablas)

Ya existen en su proyecto Catalyst (no hace falta recrearlas):
- Catálogos: `di_usuarios`, `di_companias`, `di_puc`, `di_conceptos`, `di_fiscal`, `di_fiscal_aj`, `di_reglas`
- Operación ligera: `di_cargas`, `di_runs`, `di_gestion` *(solo delta vivo; el histórico de 12k+ filas vive en `di_gestion_base.parquet` en Stratus)*, `di_locks`, `di_jobs`
- Seguridad portal: `ws_usuarios`

> [!TIP]
> Si el entorno `Development` tiene las 6 tablas pesadas antiguas (`di_aux`, `di_res_mov`, `di_dian`, `di_erp`, `di_prov`, `di_res_fact`) ocupando filas del límite de 25.000, una vez validado el Lakehouse puede truncar o eliminar esas 6 tablas en Data Store y el proyecto quedará con **< 2.500 filas en total**.

---

## 4. Configuración del Servicio AppSail (`workspace-dian-dev2`)

1. Despliega directamente desde **Catalyst CLI** (`catalyst deploy --only appsail`): `catalyst.json` apunta al servicio **`workspace-dian-dev2`** y `app-config.json` configura automáticamente:
   - **Runtime:** `Python 3.11`
   - **Memory:** `2048 MB` *(arranque conservador; ver Sección 5 para criterios reales de reducción a `1024 MB`)*
   - **Startup Command:** `python3 app.py` *(inyecta `vendor_linux/` automáticamente en Linux y arranca `waitress.serve(..., threads=8)`)*
2. **Único ajuste puntual en Catalyst Console (solo la 1.ª vez):** `app-config.json` no soporta la llave de disco y Catalyst asigna **256 MB** por defecto al crear un AppSail. Como `vendor_linux/` ocupa `166.7 MB`, apenas se cree el servicio entra a **Catalyst Console › Serverless › AppSail › `workspace-dian-dev2` › Configuration › App Execution Settings** y sube **Disk Size** a **`1024 MB` (o `2048 MB`)**. Ese ajuste persiste en todos los despliegues CLI futuros.
3. Variables de entorno predefinidas en `app-config.json`:
   - `WORKSPACE_BACKEND=lakehouse`
   - `MARVAL_LAKEHOUSE_MODE=catalyst`
   - `MARVAL_STRATUS_BUCKET=dian-archivos-dev`
   - `MARVAL_CACHE_SEGMENT=dian_cache`
   - `MARVAL_LAKEHOUSE_PREFIX=lakehouse`
   - `MARVAL_LAKEHOUSE_TMP=/tmp/lakehouse`
   - `MARVAL_DUCKDB_MEM=384MB` *(techo global compartido entre los 8 hilos de Waitress vía `_DUCK_ROOT.cursor()`)*
   - `MARVAL_DUCKDB_THREADS=2`
   - `MARVAL_DS_MAX_CONCURRENT=8`
   - `MARVAL_DS_VER_TTL=2` *(TTL en segundos del caché local de `ds_version`)*
   - `MARVAL_RES_MOV_BUCKETS=8` *(cantidad de buckets deterministas `b0`..`b7` para `di_res_mov`)*
   - `MARVAL_LOCK_TTL=180`
   - `MARVAL_JOB_STALE_SEC=300` *(umbral de expiración para jobs huérfanos en `di_jobs`, mínimo `120` s)*
   - `MARVAL_SCHEMA_PUBLICO=1` *(cambiar a `"0"` en producción una vez verificado `check_schema`)*
   - `MARVAL_PERF=1`

---

## 5. Eficiencia de RAM y Viabilidad Real para Reducir AppSail a `1024 MB` (−50 % Costo)

El servicio se despliega inicialmente en **`2048 MB`** para operar con holgura durante el arranque, pero la arquitectura fue diseñada para poder bajar a **`1024 MB`** (reduciendo a la mitad el costo por GB-minuto de AppSail) sin comprometer estabilidad:

### Presupuesto real de memoria (dataset de 61.56 MB SQLite → 6.11 MB Parquet ZSTD)
| Componente | Consumo típico (RSS) | Pico acotado | Control implementado |
|---|---:|---:|---|
| Python 3.11 + Flask + Waitress + `vendor_linux` | 160–220 MB | 240 MB | 1 solo proceso (`threads=8`) |
| DuckDB (`:memory:` raíz única compartida) | 40–120 MB | **384 MB** (techo real global) | `_DUCK_ROOT` único + `root.cursor()` por hilo + spill a `/tmp/lakehouse/_spill` |
| Pandas + Motor de conciliación (`MARVAL S.A.S.`, 24k movs) / Carga Excel | 40–90 MB | 160 MB (transitorio) | `del df` en `write_parquet_zstd()`, `archivos.clear()` en `finally`, `gc.collect()` |
| Caché L1 `gzip` de `/api/dian` (máx. 16 entradas) | 1–5 MB | ~12 MB | LRU de 16 vistas (~687 KB por tablero completo en gzip) |
| **Total estimado en contenedor AppSail** | **~300–450 MB** | **~650–750 MB** | Holgura > 250 MB incluso en `1024 MB` |

### Criterios medibles para decidir el recorte `2048 MB` → `1024 MB`
Después de **1–2 semanas** de operación real en Development/Production:
1. Monitorear `rss_mb` en los logs `[PERF]` de AppSail (emitidos en cada `ejecutar`, `publicar`, `importar`) y en el endpoint **Mantenimiento** (`GET /api/dian/dm/mantenimiento`, campo `rss_mb`).
2. Confirmar que el **pico sostenido de `rss_mb`** durante conciliación de la compañía más grande + 3–5 usuarios simultáneos en tablero/reportes se mantiene **< 700 MB** sin reinicios OOM (`exit 137`).
3. Si se cumple el criterio: bajar `"memory": 1024` en `app-config.json` y, opcionalmente, ajustar `"MARVAL_DUCKDB_MEM": "256MB"` para conservar ≥ 30 % de margen libre ante picos de carga Excel/Pandas.
4. Mantener `2048 MB` únicamente si se incorporan módulos adicionales de alto volumen al mismo AppSail o si el auxiliar activo supera ~250.000 filas concurrentes.

---

## 6. Pasos de Despliegue y Migración Inicial

```powershell
# 1. Entrar a la carpeta del proyecto Lakehouse
cd "d:\Users\jdflorez\OneDrive - MARVAL S.A.S\Documentos\Analitica_DataRepo\projects\Pruebas_Cartera\WorkSpace_DIAN_Lakehouse"

# 2. Verificar sesión Catalyst CLI y desplegar el servicio AppSail (workspace-dian-dev2)
catalyst deploy --only appsail
```

3. **Verificar esquema en caliente** (como usuario `admin` logueado en la URL de `workspace-dian-dev2`, o directo mientras `MARVAL_SCHEMA_PUBLICO=1`):
   - `GET /api/dian/dev/check_schema` → debe devolver `"ok": true`, `"tables_ok": 16`, `"stratus_ok": true`, `"cache_ok": true`.
   - En producción, una vez verificado, cambia `"MARVAL_SCHEMA_PUBLICO": "0"` en `app-config.json`.
4. **Migrar `dian.db` hacia Catalyst Lakehouse (reemplazo completo de inicialización):**
   - La migración desde `dian.db` opera siempre como **reemplazo completo** (`alcance_migracion: "reemplazo_completo"`), pensado como operación única de inicialización o corte limpio del módulo. Si luego te entregan un `dian.db` más reciente antes de salir a producción, puedes volver a ejecutarla sin riesgo de duplicados: reemplaza las particiones vigentes y limpia automáticamente de `ws_manifest` cualquier partición obsoleta (incluyendo particiones heredadas por compañía de versiones anteriores de `di_res_mov`).
   - **Opción recomendada (web UI):** entra en **Gestor de datos › Migración (dian.db) › 3. Leer .db desde Catalyst Stratus** (ej. `migracion/dian.db` en `dian-archivos-dev`), haz clic en *Cargar desde Stratus → Analizar → Ejecutar migración ahora* (corre en segundo plano con progreso y cuadre automático).
   - **Opción CLI/cURL:** `POST /api/dian/dm/migrar/subir-y-ejecutar` (multipart `archivo=@dian.db`) o `python scripts/migrar_db_a_lakehouse.py --db ruta/a/dian.db`.
   - Verifica en **Gestor de datos › Explorador** (`GET /api/dian/dm/resumen`) y **Mantenimiento** (`GET /api/dian/dm/mantenimiento`) las tablas Parquet, particiones, `rss_mb`, prueba Stratus y esquema.
5. **Mantenimiento periódico (endpoints admin):**
   - `POST /api/dian/dm/mantenimiento/compactar-gestion`: fusiona el delta vivo de `di_gestion` (Data Store) hacia `di_gestion_base.parquet` (Stratus) bajo lock distribuido y vacía el delta.
   - `POST /api/dian/dm/mantenimiento/gc-stratus`: elimina por lotes versiones `.parquet` obsoletas en Stratus con antigüedad confirmada ≥ 15 minutos (`min_age_sec=900`, respaldada por timestamp epoch embebido en el nombre de objeto).
   - `POST /api/dian/dm/mantenimiento/cache/limpiar`: invalida versiones de Lakehouse, catálogos, gestión y caché L1 `gzip` del tablero.

---

## 7. Operación Local Offline (Desarrollo y QA a costo \$0)

```powershell
$env:MARVAL_LAKEHOUSE_MODE = "local"
$env:MARVAL_PERF = "1"
python -m unittest discover -s pruebas -v
python scripts\benchmark_lakehouse.py
```
