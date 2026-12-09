# WorkSpace MARVAL — Ingresos vs DIAN (`Catalyst Lakehouse`)

Aplicación web de conciliación contable (**Operación Contable › Ingresos vs DIAN**) construida sobre una arquitectura **100 % nativa de Zoho Catalyst en patrón Lakehouse**: datos masivos en **Parquet ZSTD** sobre **Catalyst Stratus**, consultas analíticas con **DuckDB** in-memory sobre caché local efímera, y metadatos/catálogos/locks en **Catalyst Data Store ligero**.

> **Servicio activo en Development (`Cartera-pruebas`):** `workspace-dian-dev2`
> **Resultado medido en vivo:** **61.56 MB** (SQLite) → **6.05 MB** en Stratus Parquet (**−90.2 %** almacenamiento, 35 archivos) · **< 2,500 filas** en Data Store · tablero `gzip` **−92.0 %** payload (**92–159 ms** en caché L1) · **37 / 37 pruebas OK** con paridad contable **\$0.00**.

---

## 1. ¿Qué resuelve este aplicativo?

Cruza automáticamente cuatro fuentes contables y de facturación electrónica para garantizar que:
1. **Cada factura o nota crédito reportada en la DIAN** tenga su registro equivalente en el auxiliar contable de JD Edwards (ajustado por factor proporcional y reglas fiscales cuando aplica).
2. **Cada ingreso registrado en libros** tenga respaldo en una factura electrónica válida o quede trazado y gestionado por área responsable (**Gestión de No facturados**).
3. El equipo financiero cuente con **Tablero ejecutivo**, **Conciliaciones por compañía (NIT matriz)**, **Balance de prueba**, **Conciliación de Facturación Electrónica (FE)** y **Reportes descargables en Excel** con control de acceso granular (RBAC).

---

## 2. Componentes de Zoho Catalyst utilizados

La arquitectura aprovecha **5 servicios nativos de Zoho Catalyst**, asignando a cada componente exactamente el rol donde es más rápido y económico:

```mermaid
flowchart LR
    USR["Usuarios / Navegador\n(index.html · gzip -92 %)"] --> AUTH["Catalyst Authentication\n(Native Auth + RBAC ws_usuarios)"]
    AUTH --> AS

    subgraph AS["Catalyst AppSail · workspace-dian-dev2 (Python 3.11 · 2048 MB RAM · 1 GB Disco)"]
        WS["Flask + Waitress\n(1 proceso × 8 threads)"]
        L1["Caché L1 HTTP\n(16 vistas gzip + single-flight ?async=1)"]
        DK["DuckDB raíz compartida\n(_DUCK_ROOT 384 MB global\n+ root.cursor() por hilo)"]
        TMP["Caché local /tmp/lakehouse/\n(sync incremental atómico)"]
        WS --> L1 --> DK --> TMP
    end

    TMP <-->|"PUT/GET inmutable\nParquet ZSTD (6.05 MB · 35 arch)"| ST["Catalyst Stratus\nBucket: dian-archivos-dev\n7 tablas pesadas + staging .json.gz"]
    WS <-->|"ZCQL / REST\n(< 2.500 filas totales)"| DS["Catalyst Data Store\n16 tablas ligeras\n(ws_manifest, catálogos, locks, jobs, delta)"]
    WS <-->|"2 llaves · TTL 2 s"| CA["Catalyst Cache\nSegmento: dian_cache\nlh:dian:ver · lh:dian:ds_ver"]
```

| Componente Catalyst | Recurso en `Cartera-pruebas` | Para qué se usa | Por qué se eligió este diseño | Consumo real medido |
|---|---|---|---|---|
| **AppSail** | `workspace-dian-dev2` (`python_3_11`, `2048 MB`, disco `1024 MB`) | Servidor web Flask/Waitress (8 hilos), motor de conciliación (`motor.py`) y consultas DuckDB sobre `/tmp/lakehouse/` | Ejecuta SQL columnar local en milisegundos sin pagar lecturas masivas de Data Store; caché L1 `gzip` + *single-flight* protege contra timeout de 30 s | **~124 MB** arranque · **300–487 MB** en uso real *(viable bajar a `1024 MB` tras validar 1–2 semanas)* |
| **Stratus** *(Object Storage)* | Bucket `dian-archivos-dev` · prefijo `lakehouse/dian/` | Almacena las **7 tablas pesadas** en `.parquet` ZSTD inmutables (`di_aux`, `di_dian`, `di_erp`, `di_prov`, `di_res_fact`, `di_res_mov` en **8 buckets `b0..b7`**, `di_gestion_base`) y staging temporal `.json.gz` de cargas | Comprime **~90 %** respecto a SQLite/filas planas, no consume cuota de filas de Data Store y escala a años de histórico a costo mínimo | **6.05 MB** en **35 archivos** para 203,488 filas |
| **Data Store** | **16 tablas ligeras** (3 nuevas Lakehouse + 13 de catálogos/operación) | Guarda punteros atómicos (`ws_manifest`), secuencias de IDs (`__seq__`), catálogos maestros, `di_cargas`, `di_runs`, locks (`di_locks`), jobs (`di_jobs`), overrides (`lh_manual`, `lh_usu_manual`), delta vivo (`di_gestion`) y usuarios (`ws_usuarios`) | Operaciones transaccionales pequeñas con lectura/escritura puntual, manteniendo el proyecto muy por debajo del límite de 25,000 filas de Development | **< 2,500 filas** en total (0 tablas pesadas en Data Store) |
| **Cache** | Segmento `dian_cache` | Solo **2 llaves de versión**: `lh:dian:ver` (Parquet) y `lh:dian:ds_ver` (Data Store), con TTL local de `2 s` (`MARVAL_DS_VER_TTL`) | Permite detectar cambios entre hilos/instancias con 1–2 `cache_get` rápidos sin re-consultar `ws_manifest` ni catálogos en cada petición | **2 llaves** (< 1 KB) · ≤ 2 `cache_get` por ventana TTL |
| **Authentication** | Native Authentication + `ws_usuarios` | Inicio de sesión corporativo, auto-provisión del primer `App Administrator` y árbol de permisos RBAC por módulo y acción | Seguridad gestionada por Catalyst con caché de huella de sesión y permisos granulares (ver, cargar, publicar, editar, descargar, eliminar) | Integrado en `app.py` y `config/auth.py` |

*(No se requieren Catalyst Functions ni Crons externos: los trabajos pesados corren como jobs asíncronos rastreados en `di_jobs` con heartbeat y locks distribuidos en `di_locks`, y las tareas de mantenimiento —compactación de gestión y GC de Stratus— se disparan desde **Gestor de datos › Mantenimiento**.)*

---

## 3. Estructura del proyecto

```text
WorkSpace_DIAN_Lakehouse/
├── app.py                              # Entrada Flask + Waitress (8 threads), inyección vendor_linux/, perf y gzip
├── app-config.json                     # Runtime Python 3.11, 2048 MB RAM y variables MARVAL_*
├── catalyst.json                       # Enlace al servicio AppSail (workspace-dian-dev2)
├── core/
│   ├── catalyst_client.py              # SDK Catalyst 1.5.0 (Data Store, Stratus, Cache, Auth, rss_mb, modo local)
│   ├── lakehouse.py                    # LakehouseManager, DuckDB raíz compartida 384 MB, Parquet ZSTD, GC seguro
│   ├── locks_jobs.py                   # Locks distribuidos (with_lock + heartbeat), jobs async y parse_epoch()
│   └── excel_utils.py                  # Respuestas adjuntas .xlsx/.csv
├── config/
│   ├── auth.py                         # Árbol de permisos RBAC (UTF-8 limpio) y resolución de usuarios Catalyst
│   └── rutas.py                        # Rutas locales para ejecución offline
├── modulos/dian/
│   ├── schema.py                       # 7 esquemas Parquet + 16 Data Store + bucketing di_res_mov (b0..b7)
│   ├── dominio.py                      # Reglas puras de dominio (sin I/O): NIT, factura, signos, ANULES, notas FE
│   ├── lectura.py                      # Lectores streaming Excel (calamine/openpyxl) y CSV
│   ├── cargas.py                       # Importación, staging .json.gz en Stratus, publicación y eliminación
│   ├── catalogos.py                    # Catálogos con caché TTL ds_ver y refresco selectivo de áreas
│   ├── conciliador.py                  # Orquestación por unidad (NIT), cruces manuales y persistencia atómica
│   ├── motor.py                        # Cascada de reglas de conciliación (Etapa 0..9 + anulaciones)
│   ├── consultas.py                    # Tablero, detalle de compañía (batch O(1)), balance, FE, GNF y reportes
│   ├── gestion.py                      # Gestión híbrida (di_gestion_base + delta di_gestion) y compactación
│   ├── migrador.py                     # Migración de reemplazo completo desde SQLite (dian.db) y cuadre
│   └── ingresos.py                     # Fachada pública del módulo
├── routes/
│   ├── dian_bp.py                      # Endpoints API DIAN + caché L1 gzip/single-flight en GET /api/dian
│   ├── dm_bp.py                        # Gestor de datos (Explorador, Migración y Mantenimiento)
│   └── auth_bp.py                      # Sesión, perfil (/api/me) y administración de usuarios
├── templates/index.html                # Frontend SPA completo (Dashboard, Operación, Reportes, Control)
├── pruebas/                            # 37 pruebas automatizadas (flujo, core, hardening F1–F4, paridad $0.00)
├── scripts/
│   ├── benchmark_lakehouse.py          # Benchmark integral (tiempos, Parquet, gzip, 8 hilos, rss_mb)
│   └── migrar_db_a_lakehouse.py        # CLI para migrar dian.db
├── vendor_linux/                       # Dependencias preempaquetadas Linux Python 3.11 (duckdb 1.2.2, pandas 3.1.1, zcatalyst_sdk 1.5.0)
└── .agents/skills/                     # Skills operativas de Antigravity (excluidas de deploy vía .catalystignore)
```

---

## 4. Inicio rápido (Desarrollo local y Despliegue)

### Operación local offline (costo \$0, sin conexión a Catalyst)
```powershell
cd "d:\Users\jdflorez\OneDrive - MARVAL S.A.S\Documentos\Analitica_DataRepo\projects\Pruebas_Cartera\WorkSpace_DIAN_Lakehouse"
$env:MARVAL_LAKEHOUSE_MODE = "local"
$env:MARVAL_PERF = "1"

# Correr las 37 pruebas automatizadas (incluye paridad $0.00 contra dian.db real)
python -W ignore -m unittest discover -s pruebas -v

# Correr benchmark completo con medición de almacenamiento, gzip, 8 hilos y RSS
python -W ignore scripts\benchmark_lakehouse.py

# Levantar el servidor local (http://127.0.0.1:9000)
python app.py
```

### Despliegue a Zoho Catalyst AppSail (`workspace-dian-dev2`)
```powershell
cd "d:\Users\jdflorez\OneDrive - MARVAL S.A.S\Documentos\Analitica_DataRepo\projects\Pruebas_Cartera\WorkSpace_DIAN_Lakehouse"
catalyst deploy --only appsail
```
*(Verificar después `GET /api/dian/dev/check_schema` y **Control › Gestor de datos › Mantenimiento**).*

---

## 5. Índice maestro de documentación

| Documento | Qué contiene | Cuándo consultarlo |
|---|---|---|
| **[README.md](./README.md)** *(este archivo)* | Visión general, componentes Catalyst utilizados, estructura del repo y arranque rápido | Para presentar el proyecto o incorporar a alguien nuevo |
| **[DICCIONARIO_DATOS_Y_KPIS_DIAN.md](./DICCIONARIO_DATOS_Y_KPIS_DIAN.md)** | Fórmulas exactas de KPIs y estados, trazabilidad Excel/CSV → columnas, contratos JSON y matriz de ciclo de vida | Para auditar cifras, explicar reglas contables o modificar un flujo |
| **[MODELO_DATOS_LAKEHOUSE_DIAN.md](./MODELO_DATOS_LAKEHOUSE_DIAN.md)** | Detalle de las 23 tablas (7 Parquet + 16 Data Store), particionamiento, buckets `b0..b7`, ER Mermaid y SQL DuckDB | Para consultar tablas, columnas, llaves y relaciones |
| **[Modelo_datos_DIAN_Lakehouse.html](./Modelo_datos_DIAN_Lakehouse.html)** | Diagrama ER interactivo navegable en el navegador (filtros por capa `PQ`/`DS`, grupos, búsqueda y vista *Optimizado*) | Para explorar visualmente el modelo y sus relaciones |
| **[ESQUEMA_LAKEHOUSE_CATALYST.md](./ESQUEMA_LAKEHOUSE_CATALYST.md)** | Guía de despliegue Catalyst, definición de las 3 tablas nuevas, variables `MARVAL_*` y criterios para bajar RAM a `1024 MB` | Para desplegar en un entorno nuevo o ajustar recursos en Catalyst |

---

## 6. Skills de Antigravity incluidas (`.agents/skills/`)

- **`catalyst-lakehouse-ops`**: auditoría en vivo de logs `[PERF]`, `rss_mb`, `ws_manifest`, `di_jobs`, `di_locks`, Stratus y rutinas de mantenimiento (compactación y GC).
- **`catalyst-lakehouse-deploy`**: validación previa (tests, paridad, compatibilidad `duckdb 1.2.2` / `pandas 3.1.1` / `zcatalyst_sdk 1.5.0`), despliegue CLI y smoke test.
- **`lakehouse-nuevo-modulo`**: plantilla reutilizable para construir nuevos módulos de WorkSpace (Recaudo, Bancos, Desistimientos, Sobregiros) sobre el mismo motor Lakehouse.
