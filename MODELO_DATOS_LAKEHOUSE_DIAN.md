# Modelo y Arquitectura de Datos · Ingresos vs DIAN (Catalyst Lakehouse)

> **Para quién es este documento:** para cualquier persona técnica, analista o asistente que necesite entender a fondo cómo están almacenados, particionados, cacheados y relacionados los datos en la versión **Catalyst Lakehouse** (`WorkSpace_DIAN_Lakehouse`, servicio `workspace-dian-dev2`), sin tener que leer todo el código fuente.
> Acompaña al diagrama interactivo [Modelo_datos_DIAN_Lakehouse.html](file:///D:/Users/jdflorez/OneDrive%20-%20MARVAL%20S.A.S/Documentos/Analitica_DataRepo/projects/Pruebas_Cartera/WorkSpace_DIAN_Lakehouse/Modelo_datos_DIAN_Lakehouse.html).
> Se describe la **estructura exacta implementada** (tablas, columnas, llaves, particiones y flujos) sin incluir datos confidenciales; los ejemplos son ilustrativos.
> **Fuentes de verdad:** `modulos/dian/schema.py`, `core/lakehouse.py`, `core/locks_jobs.py`, `modulos/dian/conciliador.py`, `modulos/dian/consultas.py`, `modulos/dian/cargas.py`, `modulos/dian/gestion.py` y `modulos/dian/motor.py`.

---

## 1. Qué hace el módulo y cómo evolucionó la arquitectura

El objetivo de negocio sigue siendo exactamente el mismo: comprobar que **cada factura electrónica reportada en la DIAN esté registrada en contabilidad (libros)** por el valor esperado, y que **cada ingreso en libros tenga su factura detrás**. Lo que no cuadra queda como diferencia o movimiento no facturado y se gestiona por área responsable.

### Evolución: de SQLite monolítico a Catalyst Lakehouse 100 % nativo
En la versión anterior (`dian.db` / Capas 7.0.1), las 19 tablas vivían en un único archivo SQLite (**61.56 MB** con los datos actuales) que debía copiarse o replicarse entre disco efímero y Stratus. En **Catalyst Lakehouse**, los datos se separan según su volumen y frecuencia de cambio en **4 capas nativas de Zoho Catalyst**:

```mermaid
flowchart LR
    UI["Navegador (index.html)\nGET /api/dian?async=1 (gzip -92%)"] --> AS
    subgraph AS["Catalyst AppSail · workspace-dian-dev2 (2048 MB RAM · 8 threads)"]
        L1["Caché L1 HTTP\n(16 vistas gzip + single-flight)"]
        DK["DuckDB raíz compartida\n(_DUCK_ROOT · 384 MB global\n+ root.cursor() por hilo)"]
        TMP["Caché local efímera\n/tmp/lakehouse/dian/\n(sync incremental atómico)"]
        L1 --> DK --> TMP
    end

    TMP <-->|"PUT / GET inmutable\nParquet ZSTD (6.05 MB · 35 archivos)"| ST["Catalyst Stratus\nBucket: dian-archivos-dev\n7 tablas pesadas + staging .json.gz"]
    AS <-->|"ZCQL / REST (< 2.500 filas)"| DS["Catalyst Data Store\n16 tablas ligeras\n(ws_manifest, catálogos, locks, jobs, delta)"]
    AS <-->|"2 llaves · TTL 2 s"| CA["Catalyst Cache\nSegmento: dian_cache\nlh:dian:ver · lh:dian:ds_ver"]
```

### Resultado real medido en Catalyst Development (`Cartera-pruebas`)
- **Almacenamiento pesado:** de **61.56 MB** (`dian.db`) a **6.05 MB** en Stratus (**−90.2 %**), repartidos en **35 archivos `.parquet` ZSTD**.
- **Filas en Catalyst Data Store:** **< 2,500 filas totales** (muy por debajo del tope de 25,000 filas de Development), porque las 203,488 filas pesadas viven en Stratus.
- **Memoria real en AppSail Linux:** ~**124 MB** en arranque, **160–312 MB** durante migración completa y **300–487 MB** bajo navegación intensiva (con techo global DuckDB de `384 MB`).

---

## 2. Mapa de capas, particionamiento y convenciones

El sistema administra **23 tablas lógicas** (**7 tablas pesadas en Stratus Parquet** + **16 tablas ligeras en Catalyst Data Store**):

| Capa física | Cant. | Tablas | Cómo se consulta |
|---|---:|---|---|
| **Stratus Parquet ZSTD** (`PQ`) | **7** | `di_aux`, `di_dian`, `di_erp`, `di_prov`, `di_res_fact`, `di_res_mov`, `di_gestion_base` | DuckDB `read_parquet(...)` desde `/tmp/lakehouse/` con *partition pruning* |
| **Data Store ligero** (`DS`) | **16** | `ws_manifest`, `lh_manual`, `lh_usu_manual`, `di_cargas`, `di_runs`, `di_gestion`, `di_fiscal_aj`, `di_locks`, `di_jobs`, `ws_usuarios`, `di_companias`, `di_usuarios`, `di_puc`, `di_fiscal`, `di_conceptos`, `di_reglas` | ZCQL/REST con caché L1 por versión `ds_ver` (TTL 2 s); `lh_manual` y `lh_usu_manual` se inyectan como vistas temporales DuckDB (`di_manual`, `di_usu_manual`) |
| **Stratus temporal (staging)** | — | `lakehouse/dian/_stage/<uuid>.json.gz` *(reemplaza la antigua tabla `di_stage`)* | Lectura directa al revisar o publicar una carga; se borra al publicar o descartar |
| **Catalyst Cache** | **2 llaves** | `lh:dian:ver` (manifiesto Parquet) y `lh:dian:ds_ver` (catálogos/deltas Data Store) | 1 `cache_get` por ventana TTL (2 s) para detectar cambios entre instancias |

### Estrategia de particionamiento Parquet en Stratus
Cada archivo `.parquet` es **inmutable** y se nombra `lakehouse/dian/<tabla>/part=<particion>/v<ver>_<epoch>_<hex>.parquet`. Al reescribir una partición se sube un archivo nuevo, se actualiza el puntero en `ws_manifest` de forma atómica y las versiones viejas quedan para poda local en `/tmp` y GC diferido en Stratus (`≥ 15 min`).

| Tabla Parquet | Estrategia de partición | Archivos reales (`dian.db` 61.56 MB) | Filas reales | Por qué esta partición |
|---|---|---:|---:|---|
| `di_aux` | Por **`mes`** (`2026-01`, `2026-02`, …) | 9 | 50,986 | Evita micro-archivos; publicar un mes solo reescribe ese mes |
| `di_dian` | Por **`compania`** (NIT matriz) | 8 | 22,127 | Conciliar o abrir una compañía lee únicamente 1 archivo |
| `di_res_fact` | Por **`compania`** (NIT matriz) | 8 | 22,189 | Re-ejecutar una compañía reescribe solo su partición |
| `di_res_mov` | **8 buckets deterministas (`b0`..`b7`)** vía `CRC32(compania) % 8` (`MARVAL_RES_MOV_BUCKETS=8`) | 7 | 50,986 | Evita proliferación de 100+ micro-archivos al crecer en compañías, manteniendo *pruning* por bucket + filtro `WHERE compania=?` y escritura segura bajo lock corto `bucket:di_res_mov:{b}` |
| `di_erp` | Única **`all`** | 1 | 22,206 | ~510 KB ZSTD; carga y join instantáneos en un solo archivo |
| `di_prov` | Única **`all`** | 1 | 22,202 | ~1.58 MB ZSTD; búsqueda batch de estados y no transmitidas |
| `di_gestion_base` | Única **`all`** | 1 | 12,792 | ~75 KB ZSTD; saca 12,792+ filas históricas del Data Store |

### Convenciones generales
- **Sin `FOREIGN KEY` físicas:** ni en Data Store ni en Parquet hay FKs declaradas. La integridad referencial se aplica por código (`lh_manual.aux_id` y `lh_usu_manual.aux_id` referencian al entero estable `di_aux.id`, no al `ROWID` de Data Store).
- **Secuencias monotónicas (`__seq__`):** `ws_manifest` almacena 3 filas especiales (`tabla='__seq__'`, particiones `di_aux_id`, `di_dian_id`, `di_erp_id`) para asignar IDs enteros únicos sin colisiones bajo lock distribuido (`alloc_ids`).
- **Compañía vs Unidad de conciliación:** en `di_aux` y `di_erp`, `compania` es el código JDE de 5 dígitos como texto (ej. `00101`). En `di_dian`, `di_res_fact`, `di_res_mov`, `di_runs`, `lh_manual` y `di_gestion`, `compania` es la **unidad (NIT de matriz)** (ej. `890205645`), agrupando todas las compañías JDE que comparten el mismo NIT.
- **Factura:** siempre texto completo `prefijo + consecutivo` (ej. `FEV1234`).
- **Fechas y periodos:** texto ISO (`AAAA-MM-DD`); mes de trabajo `AAAA-MM`. En `di_jobs.updated_at` y `di_locks.expires_at` se usa epoch numérico en segundos (con soporte de lectura compatible para fechas `'AAAA-MM-DD HH:MM:SS'` heredadas).

---

## 3. Las 23 tablas desmenuzadas por grupo (colores del diagrama)

### 3.1 Control Lakehouse, Cargas y Operación (morado) — *Data Store ligero*

| Tabla | Capa | Llave lógica | Para qué sirve y columnas clave |
|---|---|---|---|
| `ws_manifest` *(Nueva)* | `DS` | `key_part` (`<mod>\|<tabla>\|<part>`) | **Cerebro del Lakehouse.** Apunta cada partición lógica a su archivo `.parquet` inmutable activo en Stratus. Columnas: `key_part` (Unique), `modulo`, `tabla`, `particion`, `object_key`, `version`, `row_count`, `meta_json`, `updated_at`. También guarda secuencias (`tabla='__seq__'`). |
| `di_cargas` | `DS` | `ROWID` | Una fila por importación (`tipo`: `dian`/`prov`/`erp`/`aux`, `archivo`, `usuario`, `cargado_en`, `n`, `companias`, `meses`, `avisos`, `estado`: `Por publicar`/`Publicada`/`Descartada`/`Eliminada`, `stage_key` en Stratus, `stratus_keys`, `publicado_por`/`en`, `eliminado_por`/`en`). |
| `di_locks` | `DS` | `recurso_key` | Locks distribuidos con TTL (`MARVAL_LOCK_TTL=180` s) y *heartbeat* automático (`with_lock`). Protege `publicar:{tipo}`, `ejecutar:{comp}`, `bucket:di_res_mov:{b}`, `compactar:di_gestion`, `refrescar_areas` y secuencias `seq:*`. Columnas: `recurso_key`, `owner_job_id`, `expires_at`. |
| `di_jobs` | `DS` | `job_id` | Seguimiento de trabajos asíncronos largos (`migrar_db`, `ejecutar`, `importar:*`, `publicar:*`). Columnas: `job_id`, `tipo`, `estado`, `progreso`, `resultado_json`, `error`, `usuario`, `updated_at`. Detección automática de huérfanos vía `MARVAL_JOB_STALE_SEC=300` s. |
| `ws_usuarios` | `DS` | `email` / `prefijo` | Usuarios del portal WorkSpace y árbol de permisos RBAC (`rol`, `cargo`, `area`, `activo`, `permisos_json`, `catalyst_user_id`, `ultimo_ingreso`, auditoría). |

> [!NOTE]
> **¿Qué pasó con `di_stage`?** Se eliminó del Data Store. Las filas en borrador de una carga «Por publicar» ahora se comprimen en un archivo `.json.gz` temporal en Stratus (`di_cargas.stage_key`), ahorrando miles de escrituras y filas en Data Store.

---

### 3.2 Fuentes importadas (azul) — *Stratus Parquet ZSTD*

- **`di_dian`** *(partición: `compania` · 16 columnas)*
  - Facturas y notas crédito electrónicas reportadas ante la DIAN.
  - Llave lógica: `(compania, factura)` + consecutivo `id`.
  - Columnas: `id`, `carga_id`, `compania`, `factura`, `tipo_doc`, `cufe`, `prefijo`, `folio`, `fecha`, `nit`, `receptor`, `iva`, `total`, `valor` *(base `Total − IVA` usada en el cruce)*, `estado`, `grupo`.
- **`di_prov`** *(partición: `all` · 15 columnas)*
  - Informe del proveedor tecnológico de facturación electrónica (estados DIAN y rechazos).
  - Llave lógica: `factura`.
  - Columnas: `factura`, `carga_id`, `prefijo`, `consecutivo`, `tipo_doc`, `cufe`, `nit`, `nombre`, `total`, `base`, `fecha`, `estado_dian`, `descripcion_dian` *(prevalece sobre `di_dian.estado`)*, `estado_factura`, `rechazos`.
- **`di_erp`** *(partición: `all` · 17 columnas)*
  - Facturas emitidas en JD Edwards con su número de **`batch`** contable (puente hacia el auxiliar).
  - Llave lógica: `(compania, factura)` + consecutivo `id`.
  - Columnas: `id`, `carga_id`, `compania`, `factura`, `prefijo`, `consecutivo`, `batch`, `an8`, `cliente`, `hc`, `proyecto`, `fecha`, `iva`, `total`, `tipo_doc`, `estado_fe`, `usuario`.
- **`di_aux`** *(partición: `mes` · 23 columnas)*
  - Auxiliar contable de ingresos (solo cuentas que cumplen `di_reglas.cuentas`, por defecto `4 8???4`). Es la tabla más grande.
  - Llave: `id` (`BIGINT`, identidad estable de cada movimiento).
  - Columnas: `id`, `carga_id`, `compania`, `sucursal`, `ciudad`, `codigo_cuenta`, `an8`, `descripcion_an8` *(NIT + nombre)*, `fecha`, `libro` (`AA`, …), `descripcion_cuenta`, `documento`, `tipo_documento` (`RR`, `FX`, `TC`, `F7`…), `proyecto`, `descripcion_proyecto`, `batch`, `descripcion_batch`, `cuenta_contable`, `inicial`, `debito`, `credito`, `usuario`, `mes`.

---

### 3.3 Resultado del cruce y Overrides manuales (verde) — *Híbrido Parquet + Data Store*

- **`di_res_fact`** *(Stratus Parquet · partición: `compania` · 18 columnas)*
  - Una fila por factura DIAN conciliada. Llave lógica: `(compania, factura)`.
  - Columnas: `compania`, `factura`, `fecha`, `mes`, `nit`, `receptor`, `tipo_doc`, `valor_dian`, `esperado` *(ajustado por factor/fiscal)*, `libros`, `diferencia` (`esperado − libros`), `estado` (`Facturado`, `Pendiente de análisis`, `Sin libros`, etc.), `etapa`, `observacion`, `n_mov`, `usuario`, `area`, `proveedor`.
- **`di_res_mov`** *(Stratus Parquet · partición: **8 buckets `b0`..`b7`** · 8 columnas)*
  - Una fila por movimiento del auxiliar. Llave lógica: `aux_id → di_aux.id`.
  - Columnas: `aux_id`, `compania`, `factura`, `estado`, `diferencia`, `etapa`, `observacion`, `area`.
  - Al conciliar una compañía, `replace_res_mov_compania()` toma lock corto `bucket:di_res_mov:{b}`, reemplaza solo las filas de esa `compania` preservando las demás compañías del mismo bucket, y sube el nuevo `.parquet` inmutable.
- **`di_runs`** *(Data Store · llave: `compania`)*
  - Última corrida de conciliación por unidad: `run_id`, `compania`, `usuario`, `ejecutado_en`, `resumen` (JSON con conteos por estado y regla), `estado`.
- **`lh_manual`** *(Nueva · Data Store · llave: `aux_id` Unique · vista DuckDB `di_manual`)*
  - Cruces manuales `movimiento → factura` hechos por usuarios. El conciliador los aplica en **Etapa 0 (`Manual`)** y nunca los sobrescribe. Columnas: `aux_id`, `compania`, `factura`, `usuario`, `creado_en`, `observacion`, `factor`.
- **`lh_usu_manual`** *(Nueva · Data Store · llave: `aux_id` Unique · vista DuckDB `di_usu_manual`)*
  - Reasignación manual del usuario responsable de un movimiento (`aux_id → usuario`), que prevalece sobre `di_aux.usuario` para determinar el `area`. Al guardar, refresca selectivamente solo la compañía afectada. Columnas: `aux_id`, `usuario`, `asignado_por`, `asignado_en`.

---

### 3.4 Gestión híbrida y Ajustes fiscales (naranja) — *Histórico Parquet + Delta Data Store*

La gestión de observaciones usa un **patrón Lambda / híbrido** para combinar escritura instantánea con bajo consumo de Data Store:

- **`di_gestion_base`** *(Stratus Parquet · partición: `all` · 10 columnas)*
  - Histórico consolidado de observaciones (12,792+ filas en ~75 KB ZSTD). Columnas: `id`, `compania`, `tipo` (`factura`/`mov`), `clave` (`factura` o `CAST(aux_id AS TEXT)`), `area`, `texto`, `usuario`, `creado_en`, `causal`, `concepto`.
- **`di_gestion`** *(Data Store · delta vivo · 10 columnas)*
  - Recibe las nuevas notas/observaciones en tiempo real (`compania`, `tipo`, `clave`, `area`, `texto`, `usuario`, `creado_en`, `causal`, `concepto`, `batch_uuid`).
  - Al leer (`gest_map()`), el sistema une `di_gestion_base` + `di_gestion` y cachea el mapa en memoria por `LH.firma_estado()`.
  - El botón **Compactar gestión** (`POST /api/dian/dm/mantenimiento/compactar-gestion`, bajo lock `compactar:di_gestion`) fusiona el delta hacia `di_gestion_base.parquet` y vacía `di_gestion` en Data Store.
- **`di_fiscal_aj`** *(Data Store · llave: `key_aj` = `unidad\|periodo\|compania\|cuenta`)*
  - Ajustes manuales de la Conciliación FE: `key_aj`, `unidad`, `periodo`, `compania`, `cuenta`, `aumento`, `ajuste`, `observacion`, `usuario`, `fecha`.

---

### 3.5 Maestros / Catálogos (rosado) — *Data Store ligero con caché TTL `ds_ver`*

Cambian con poca frecuencia y se cachean en memoria L1 por `LH.get_ds_version()` (`MARVAL_DS_VER_TTL=2` s):

| Tabla | Llave | Columnas clave y rol en el cruce |
|---|---|---|
| `di_companias` | `compania` | `nombre`, `nit`, `nombre_matriz`, `factor` (ej. `0.45`), `docs_factor` (`RR FX`), auditoría. Agrupa códigos JDE bajo un mismo NIT matriz y define el factor proporcional. |
| `di_usuarios` | `usuario` | `nombre`, `area`, auditoría. Traduce el usuario del ERP (o de `lh_usu_manual`) al área contable responsable de cada diferencia. |
| `di_puc` | `codigo` | `nombre`, `nivel`, auditoría. Plan único de cuentas usado en Balance de prueba y Conciliación FE. |
| `di_fiscal` | `key_fiscal` (`prefijo\|compania`) | `prefijo`, `compania`, `descripcion`, `pct_ajuste`, `no_facturable`, `depurar`, auditoría. Se cruza por prefijo (`codigo_cuenta LIKE prefijo%`). |
| `di_conceptos` | `concepto` | `descripcion`, `orden`, auditoría. Catálogo controlado de conceptos para clasificar gestión de pendientes y No facturados. |
| `di_reglas` | `clave` | `clave`, `valor`. Parámetros generales: `tolerancia` (`1.0` peso), `cuentas` (`4 8???4`), `campo_usuario`, `causales`, banderas de inicialización. |

---

## 4. Relaciones lógicas (diagrama ER)

```mermaid
erDiagram
    ws_manifest ||--o{ di_aux : "object_key (part=mes)"
    ws_manifest ||--o{ di_dian : "object_key (part=compania)"
    ws_manifest ||--o{ di_erp : "object_key (part=all)"
    ws_manifest ||--o{ di_prov : "object_key (part=all)"
    ws_manifest ||--o{ di_res_fact : "object_key (part=compania)"
    ws_manifest ||--o{ di_res_mov : "object_key (part=b0..b7)"
    ws_manifest ||--o{ di_gestion_base : "object_key (part=all)"

    di_cargas ||--o{ di_dian : "carga_id"
    di_cargas ||--o{ di_prov : "carga_id"
    di_cargas ||--o{ di_erp : "carga_id"
    di_cargas ||--o{ di_aux : "carga_id"

    di_dian ||--o{ di_erp : "compania + factura -> batch"
    di_erp ||--o{ di_aux : "compania + batch"
    di_prov ||--o{ di_dian : "factura (estado/rechazos)"
    di_dian ||--|| di_res_fact : "compania + factura"
    di_aux ||--|| di_res_mov : "id -> aux_id"
    di_res_mov }o--|| di_res_fact : "compania + factura"

    di_aux ||--o| lh_manual : "id -> aux_id"
    di_aux ||--o| lh_usu_manual : "id -> aux_id"
    di_aux ||--o{ di_gestion : "CAST(id) -> clave (mov)"
    di_gestion }o--|| di_gestion_base : "compactar-gestion"

    di_companias ||--o{ di_aux : "compania -> NIT matriz"
    di_usuarios ||--o{ di_aux : "usuario -> area"
    di_puc ||--o{ di_aux : "codigo -> codigo_cuenta"
    di_fiscal ||--o{ di_aux : "prefijo LIKE"
    di_conceptos ||--o{ di_gestion : "concepto"
```

### Resumen de relaciones clave
- **Control y almacenamiento:** `ws_manifest.object_key` → archivos `.parquet` de las 7 tablas pesadas en Stratus; `di_{dian,prov,erp,aux}.carga_id` → `di_cargas.ROWID`.
- **Cruce principal:** `di_dian (compania, factura)` → `di_erp (compania, factura)` (obtiene `batch`) → `di_aux (compania, batch)` → `di_res_mov.aux_id` → `di_res_fact (compania, factura)`; `di_prov.factura` complementa el estado DIAN y detecta facturas *no transmitidas* (en batch O(1)).
- **Overrides y gestión:** `lh_manual.aux_id`, `lh_usu_manual.aux_id` y `di_gestion / di_gestion_base (tipo='mov', clave)` apuntan al entero estable `di_aux.id`.

---

## 5. Cómo operan la conciliación, las consultas y la concurrencia

### 5.1 Motor de conciliación (`conciliador.py` + `motor.py`)
1. **Lock por unidad (`ejecutar:{comp}`):** evita que dos usuarios concilien o modifiquen cruces manuales (`cruce_manual`, `deshacer_manual`, `quitar_propuestas`) de la misma compañía al tiempo.
2. **Base de trabajo (`_base_trabajo`):** DuckDB lee `di_aux` y `di_erp` de los códigos JDE de la unidad, `di_dian` (1 archivo por *pruning*) y `di_prov`. Asigna factura preliminar a cada movimiento por `(compania, batch)` desempatando por `an8` y luego por NIT extraído de `descripcion_an8`.
3. **Cascada de reglas (`motor.py`):** aplica en orden estricto (sin reasignar movimientos ya cruzados):
   - **Etapa 0:** `Manual` (`lh_manual`)
   - **Etapas 1–3:** Coincidencia directa por factura → por BATCH → BATCH + tercero/documento
   - **Etapas 4–8:** Variables 1..5 (cuenta contable, notas `TC`, factor proporcional `RR/FX`, reglas `RR`, uso no autorizado + `F7`)
   - **Etapa 9 y cierre:** Complementos (NIT/fecha, mismo cliente/día) → Anulaciones/reclasificaciones que suman 0 → `Pendiente de análisis` / `No facturado`
4. **Persistencia atómica:**
   - Escribe `di_res_fact` (partición `compania`) con `LH.write_partition(...)`.
   - Escribe `di_res_mov` (bucket `res_mov_bucket(comp)`) con `replace_res_mov_compania(...)` bajo lock corto de bucket.
   - Actualiza `di_runs`, incrementa `lh:dian:ver` + `lh:dian:ds_ver` y libera memoria (`del df`, `gc.collect()`).

### 5.2 Motor de consultas y caché (`core/lakehouse.py` + `routes/dian_bp.py`)
- **Techo global real de RAM en DuckDB:** una única instancia raíz `_DUCK_ROOT = duckdb.connect(":memory:")` con `SET memory_limit = '384MB'` y `SET threads = 2`, compartida por los 8 hilos de Waitress mediante cursores aislados (`root.cursor()` en `threading.local()`).
- **Tablero `GET /api/dian?async=1`:** caché L1 en memoria (LRU de 16 vistas) con compresión `gzip` (**8.5 MB → 687 KB, −92.0 %**), patrón *single-flight* (evita cálculos duplicados concurrentes) y respuesta `202` tras 20 s en arranques fríos para no golpear el timeout de 30 s de Catalyst. Auto-invalidación exacta por `LH.firma_estado()`.
- **Migración `dian.db`:** opera como **reemplazo completo** (`alcance_migracion: "reemplazo_completo"`), ideal para inicialización o corte limpio; limpia automáticamente de `ws_manifest` cualquier partición obsoleta si se re-migra un `.db` más reciente.

---

## 6. Consultas típicas en DuckDB (sobre vistas del Lakehouse)

```sql
-- 1. Movimientos con su resultado y responsable efectivo (respetando lh_usu_manual)
SELECT x.compania, x.mes, x.batch, x.codigo_cuenta, m.factura, m.estado, m.etapa,
       COALESCE(k.usuario, x.usuario) AS usuario, m.area
FROM di_aux x
LEFT JOIN di_res_mov    m ON m.aux_id = x.id
LEFT JOIN di_usu_manual k ON k.aux_id = x.id;

-- 2. Facturas DIAN con diferencia pendiente de análisis
SELECT d.compania, d.factura, d.valor, r.esperado, r.libros, r.diferencia, r.estado
FROM di_dian d
LEFT JOIN di_res_fact r ON r.compania = d.compania AND r.factura = d.factura
WHERE r.estado = 'Pendiente de análisis';

-- 3. Ingresos en libros sin factura (base de Gestión de No facturados)
SELECT x.id, m.compania, x.fecha, x.batch, x.cuenta_contable,
       (ABS(COALESCE(x.credito,0)) - ABS(COALESCE(x.debito,0))) AS ingreso, m.area
FROM di_aux x
JOIN di_res_mov m ON m.aux_id = x.id
WHERE m.estado = 'No facturado' AND COALESCE(m.etapa, '') = '';
```

---

## 7. Trampas comunes y reglas de oro del Lakehouse

- **Unidad de conciliación = NIT matriz**, no código JDE individual (varios códigos en `di_companias` con el mismo NIT se concilian juntos).
- **Pruning de `di_res_mov` siempre por bucket:** nunca pases `particiones_por_tabla={"di_res_mov": [comp]}`; usa siempre `res_mov_bucket(comp)` acompañado de `WHERE compania=?`.
- **Gestión en dos capas:** consultar solo `di_gestion` en Data Store solo muestra el delta reciente (0 filas tras compactar); el historial completo siempre sale de `gest.gest_map()` (`di_gestion_base` + `di_gestion`).
- **Nombres Data Store vs vistas DuckDB:** en Data Store las tablas de overrides se llaman `lh_manual` y `lh_usu_manual`, pero `cat.small_tables_for_duckdb()` las registra en DuckDB como `di_manual` y `di_usu_manual` para mantener compatibilidad SQL.
- **Compatibilidad `pandas 3.1.1` + `duckdb 1.2.2`:** `_rows_to_dataframe()` fuerza `dtype="object"` en columnas `VARCHAR` (`int64`/`float64` en numéricas) para evitar el `StringDtype ('str')` de Pandas 3 que DuckDB 1.2.2 no reconoce.
- **Sin `FOREIGN KEY` físicas:** `eliminar_carga()` se encarga de limpiar `lh_manual` y `di_res_mov` cuando se elimina una carga `aux`.
- **Timestamps mixtos en `di_jobs` / `di_locks`:** usar `lj.parse_epoch()` al leer `updated_at` o `expires_at` para convivir sin errores con registros legacy en formato `'AAAA-MM-DD HH:MM:SS'`.

---

## 8. Glosario rápido

| Término | Significado |
|---|---|
| **AN8 / Batch / HC** | Tercero, lote contable (puente ERP ↔ auxiliar) y código de proyecto en JD Edwards |
| **Libro AA** | Libro contable real; otros libros son informativos y no cuentan como facturado |
| **TC / RR / FX / F7** | Tipos de documento contable JDE con reglas específicas en la cascada del motor |
| **Esperado / Tolerancia** | `Valor DIAN × factor ± ajustes`; margen en pesos (`±\$1`) para dar por cuadrado un cruce |
| **Parquet ZSTD** | Formato columnar comprimido (~90 % menos espacio que SQLite), leído directo por DuckDB |
| **`ws_manifest`** | Catálogo en Data Store con punteros atómicos a la versión activa de cada archivo Parquet |
| **Bucket (`b0`..`b7`)** | Agrupación determinista por `CRC32(compania) % 8` usada en `di_res_mov` para evitar micro-archivos |
| **`ds_ver` / `firma_estado`** | Versión de Data Store (TTL 2 s) + huella SHA-1 del manifiesto usada para invalidar cachés L1 |
| **GC diferido Stratus** | Borrado seguro por lotes de `.parquet` obsoletos con antigüedad confirmada ≥ 15 min |

---

## 9. Modelo optimizado de columnas (filtro «Optimizado» del diagrama HTML)

Al igual que en el análisis previo, existen **15 columnas** en las 4 tablas fuente que se almacenan al importar pero **nunca entran al cruce ni se muestran en pantallas**:

| Tabla Parquet | Columnas sin uso | Motivo |
|---|---|---|
| `di_dian` | `cufe`, `prefijo`, `folio`, `grupo` | `prefijo` y `folio` ya van en `factura`; `cufe` (96 chars) no se lee; `grupo` solo filtra al importar |
| `di_prov` | `prefijo`, `consecutivo`, `cufe`, `estado_dian` | Ya van en `factura`; el estado activo es `descripcion_dian` |
| `di_erp` | `prefijo`, `consecutivo`, `proyecto`, `estado_fe` | Ya van en `factura`; en pantalla se muestra `hc` |
| `di_aux` | `sucursal`, `ciudad`, `descripcion_proyecto` | `sucursal`/`ciudad` solo figuran como columnas nominales en `motor.py` y ninguna regla las evalúa |

Con ZSTD en Parquet estas columnas ya ocupan una fracción pequeña (el conjunto total pesa solo `6.05 MB`), pero eliminarlas en una iteración futura reduciría todavía más `di_dian` (por `cufe`) y `di_aux` sin alterar ninguna regla de negocio.
