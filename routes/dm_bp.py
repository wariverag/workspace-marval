"""Blueprint del Gestor de datos (Explorador, Migración SQLite/Stratus y Mantenimiento Lakehouse).

Compatible 100 % con la pestaña «Gestor de datos» de templates/index.html.
"""
import csv
import io
import os
import tempfile
import threading
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

from flask import Blueprint, jsonify, request, session
from openpyxl import Workbook

from config import auth, rutas
from core import catalyst_client as cc
from core import locks_jobs as lj
from core.excel_utils import MIME_XLSX, respuesta_adjunto
from modulos.dian import catalogos as cat
from modulos.dian import gestion as gest
from modulos.dian import migrador as mig
from modulos.dian.schema import LH, PARQUET_SCHEMAS, REQUIRED_DATASTORE_SCHEMA, verificar_esquema

bp = Blueprint("dm_bp", __name__)

_TABLA_META: Dict[str, Tuple[str, str, bool]] = {
    # Parquet en Stratus (solo lectura en explorador; se cargan por Importar o Migración)
    "di_aux": ("Stratus Parquet (pesadas)", "Auxiliar contable particionado por mes (.parquet ZSTD)", False),
    "di_dian": ("Stratus Parquet (pesadas)", "Facturas DIAN particionadas por compañía (.parquet ZSTD)", False),
    "di_erp": ("Stratus Parquet (pesadas)", "Facturas ERP (.parquet ZSTD)", False),
    "di_prov": ("Stratus Parquet (pesadas)", "Facturas proveedor tecnológico (.parquet ZSTD)", False),
    "di_res_fact": ("Stratus Parquet (pesadas)", "Resultado conciliación por factura (.parquet ZSTD)", False),
    "di_res_mov": ("Stratus Parquet (pesadas)", "Resultado conciliación por movimiento en buckets (.parquet ZSTD)", False),
    "di_gestion_base": ("Stratus Parquet (pesadas)", "Histórico compactado de observaciones de gestión (.parquet ZSTD)", True),
    # Data Store ligero — 3 tablas nuevas Lakehouse
    "ws_manifest": ("Lakehouse Control (nuevas)", "Punteros atómicos a particiones Parquet y secuencias de IDs", True),
    "lh_manual": ("Lakehouse Control (nuevas)", "Cruces manuales factura ↔ movimiento (sin FK a Data Store)", True),
    "lh_usu_manual": ("Lakehouse Control (nuevas)", "Reasignaciones manuales de usuario por movimiento", True),
    # Data Store ligero — catálogos y operación reutilizados
    "di_companias": ("Catálogos (Data Store ligero)", "Base de compañías, NITs y factores proporcionales", False),
    "di_usuarios": ("Catálogos (Data Store ligero)", "Base de usuarios y áreas contables", False),
    "di_puc": ("Catálogos (Data Store ligero)", "Plan único de cuentas y niveles", False),
    "di_conceptos": ("Catálogos (Data Store ligero)", "Conceptos de gestión para pendientes", False),
    "di_fiscal": ("Catálogos (Data Store ligero)", "Reglas fiscales de conciliación FE", False),
    "di_fiscal_aj": ("Catálogos (Data Store ligero)", "Ajustes manuales de conciliación FE", False),
    "di_reglas": ("Catálogos (Data Store ligero)", "Parámetros generales del módulo DIAN", False),
    "di_cargas": ("Operación (Data Store ligero)", "Historial de cargas importadas y publicadas", False),
    "di_runs": ("Operación (Data Store ligero)", "Última corrida de conciliación por compañía", False),
    "di_gestion": ("Operación (Data Store ligero)", "Delta vivo reciente de observaciones de gestión", False),
    "di_locks": ("Operación (Data Store ligero)", "Locks distribuidos de publicación y conciliación", False),
    "di_jobs": ("Operación (Data Store ligero)", "Trabajos asíncronos en segundo plano", False),
    "ws_usuarios": ("Seguridad WorkSpace", "Usuarios y permisos del portal", False),
}

_MIG_LOCK = threading.Lock()
_MIG_TOKENS: Dict[str, Dict[str, Any]] = {}


def _deny(accion: str):
    if not auth.permitido("di-dm", accion):
        return jsonify(error="Sin permiso para el Gestor de datos"), 403
    return None


def _local_db_info() -> Dict[str, Any]:
    try:
        p = os.path.join(rutas.carpeta("dian"), "dian.db")
        if os.path.isfile(p):
            return {"disponible": True, "ruta": p, "tamano_mb": round(os.path.getsize(p) / 1048576.0, 2)}
    except Exception:
        pass
    return {"disponible": False, "ruta": "", "tamano_mb": 0}


def _get_mig_entry(token: str) -> Dict[str, Any]:
    with _MIG_LOCK:
        entry = _MIG_TOKENS.get(str(token or "").strip())
    if not entry or not os.path.isfile(entry.get("path", "")):
        raise ValueError("La sesión de migración expiró o el archivo .db ya no está en /tmp. Vuelva a cargarlo.")
    return entry


def _query_table(
    tabla: str,
    filtro_col: str = "",
    filtro_val: str = "",
    q: str = "",
    pagina: int = 1,
    por_pag: int = 100,
) -> Dict[str, Any]:
    is_pq = tabla in PARQUET_SCHEMAS
    if not is_pq and tabla not in REQUIRED_DATASTORE_SCHEMA:
        raise KeyError(tabla)
    cols = [c for c, _ in PARQUET_SCHEMAS[tabla]] if is_pq else (["ROWID"] + list(REQUIRED_DATASTORE_SCHEMA[tabla]))
    fc = filtro_col if filtro_col in cols else ""
    fv = (filtro_val or "").strip()
    ql = (q or "").strip().lower()

    if is_pq:
        where_parts: List[str] = []
        params: List[Any] = []
        if fc and fv:
            where_parts.append(f"LOWER(CAST({fc} AS VARCHAR)) LIKE ?")
            params.append(f"%{fv.lower()}%")
        w_sql = (" WHERE " + " AND ".join(where_parts)) if where_parts else ""
        if ql:
            sample = LH.query_dicts(f"SELECT * FROM {tabla}{w_sql} LIMIT 300", params, tablas=[tabla])
            filt = [r for r in sample if ql in " ".join(str(r.get(c) or "") for c in cols).lower()]
            total = len(filt)
            filas = filt[(pagina - 1) * por_pag : pagina * por_pag]
            muestra = True
        else:
            total = int(LH.query_tuples(f"SELECT COUNT(*) FROM {tabla}{w_sql}", params, tablas=[tabla])[0][0] or 0)
            filas = LH.query_dicts(f"SELECT * FROM {tabla}{w_sql} LIMIT ? OFFSET ?", params + [por_pag, (pagina - 1) * por_pag], tablas=[tabla])
            muestra = False
    else:
        all_rows = cc.zcql_fetch_all(tabla, "*")
        if fc and fv:
            fvl = fv.lower()
            all_rows = [r for r in all_rows if fvl in str(r.get(fc) or "").lower()]
        if ql:
            all_rows = [r for r in all_rows if ql in " ".join(str(r.get(c) or "") for c in cols).lower()]
        total = len(all_rows)
        filas = all_rows[(pagina - 1) * por_pag : pagina * por_pag]
        muestra = False

    paginas = max(1, -(-total // por_pag))
    meta = _TABLA_META.get(tabla, ("Otras", "", False))
    return {
        "tabla": tabla,
        "capa": "stratus_parquet" if is_pq else "datastore_ligero",
        "columnas": cols,
        "filas": filas,
        "total": total,
        "pagina": min(pagina, paginas),
        "paginas": paginas,
        "nueva_catalyst": meta[2],
        "editable_carga": False,
        "motivo_solo_lectura": "Gestionada por el Lakehouse (use Importar informes, Control › Parámetros o Migración)." if is_pq else "Use Control › Parámetros o Migración para modificar.",
        "muestra_parcial": muestra,
    }


# ------------------------------------------------------------------ Explorador
@bp.get("/api/dian/dm/resumen")
@auth.requiere("di-dash", "ver")
def dm_resumen():
    d = _deny("ver")
    if d:
        return d
    conteos = str(request.args.get("conteos") or "").strip() in ("1", "true", "si")
    st = LH.stats()
    tablas: List[Dict[str, Any]] = []
    for t in PARQUET_SCHEMAS:
        meta = _TABLA_META.get(t, ("Stratus Parquet (pesadas)", "", False))
        info = st["tablas_parquet"].get(t, {"particiones": 0, "filas": 0, "bytes_tmp": 0})
        tablas.append({
            "tabla": t,
            "bloque": meta[0],
            "descripcion": meta[1],
            "capa": "stratus_parquet",
            "nueva_catalyst": meta[2],
            "editable_carga": False,
            "filas": info["filas"],
            "particiones": info["particiones"],
            "bytes_tmp": info["bytes_tmp"],
        })
    for t in REQUIRED_DATASTORE_SCHEMA:
        meta = _TABLA_META.get(t, ("Data Store ligero", "", False))
        cnt = None
        if conteos:
            try:
                cnt = len(cc.zcql_fetch_all(t, "ROWID"))
            except Exception:
                cnt = None
        tablas.append({
            "tabla": t,
            "bloque": meta[0],
            "descripcion": meta[1],
            "capa": "datastore_ligero",
            "nueva_catalyst": meta[2],
            "editable_carga": False,
            "filas": cnt,
        })
    return jsonify(
        ok=True,
        backend="catalyst" if cc.is_catalyst_mode() else "local",
        backend_motor="lakehouse",
        total_tablas=len(tablas),
        nuevas=sum(1 for x in tablas if x["nueva_catalyst"]),
        editables=0,
        stratus_bucket=cc.stratus_bucket_name(),
        local_db=_local_db_info(),
        lakehouse=st,
        tablas=tablas,
    )


@bp.get("/api/dian/dm/tabla/<tabla>")
@auth.requiere("di-dash", "ver")
def dm_tabla(tabla):
    d = _deny("ver")
    if d:
        return d
    pagina = max(1, int(request.args.get("pagina") or 1))
    por_pag = max(1, min(500, int(request.args.get("por_pagina") or 100)))
    try:
        res = _query_table(
            tabla,
            filtro_col=request.args.get("filtro_col") or "",
            filtro_val=request.args.get("filtro_val") or "",
            q=request.args.get("q") or "",
            pagina=pagina,
            por_pag=por_pag,
        )
        return jsonify(**res)
    except KeyError:
        return jsonify(error="Tabla no reconocida"), 404


@bp.get("/api/dian/dm/tabla/<tabla>/exportar")
@auth.requiere("di-dash", "ver")
def dm_tabla_exportar(tabla):
    d = _deny("descargar")
    if d:
        return d
    fmt = (request.args.get("formato") or "xlsx").strip().lower()
    try:
        res = _query_table(
            tabla,
            filtro_col=request.args.get("filtro_col") or "",
            filtro_val=request.args.get("filtro_val") or "",
            pagina=1,
            por_pag=50000,
        )
    except KeyError:
        return jsonify(error="Tabla no reconocida"), 404
    cols = res["columnas"]
    filas = res["filas"]
    if fmt == "csv":
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(cols)
        for r in filas:
            w.writerow([r.get(c, "") for c in cols])
        return respuesta_adjunto(f"{tabla}.csv", buf.getvalue().encode("utf-8-sig"), "text/csv; charset=utf-8")
    wb = Workbook(write_only=True)
    ws = wb.create_sheet(tabla[:31])
    ws.append(cols)
    for r in filas:
        ws.append([r.get(c, "") for c in cols])
    out = io.BytesIO()
    wb.save(out)
    return respuesta_adjunto(f"{tabla}.xlsx", out.getvalue(), MIME_XLSX)


# ------------------------------------------------------------------ Mantenimiento
@bp.get("/api/dian/dm/mantenimiento")
@auth.requiere("di-dash", "ver")
def dm_mantenimiento():
    d = _deny("ver")
    if d:
        return d
    now = int(time.time())
    locks_raw = cc.zcql_fetch_all("di_locks", "*")
    locks = []
    for r in locks_raw:
        exp = lj.parse_epoch(r.get("expires_at"))
        rest = max(0, exp - now)
        locks.append({
            "recurso_key": str(r.get("recurso_key") or ""),
            "owner_job_id": str(r.get("owner_job_id") or ""),
            "activo": exp > now,
            "restante_s": rest,
        })
    jobs_raw = cc.zcql_fetch_all("di_jobs", "*", order_by="ROWID DESC")[:50]
    jobs = [lj._norm_job(r) for r in jobs_raw]
    for j in jobs:
        if j.get("updated_at"):
            j["updated_at"] = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(int(j["updated_at"])))
    return jsonify(
        ok=True,
        esquema=verificar_esquema(),
        local_db=_local_db_info(),
        locks=locks,
        jobs=jobs,
        lakehouse=LH.stats(),
        rss_mb=cc.rss_mb(),
    )


@bp.post("/api/dian/dm/mantenimiento/stratus-test")
@auth.requiere("di-dash", "ver")
def dm_stratus_test():
    d = _deny("editar")
    if d:
        return d
    t0 = time.perf_counter()
    key = f"{cc.lakehouse_prefix()}/dian/_health_{uuid.uuid4().hex[:8]}.txt"
    payload = b"marval-lakehouse-ok"
    try:
        cc.stratus_put(key, payload, content_type="text/plain")
        got = cc.stratus_get(key)
        cc.stratus_delete(key)
        ok = got == payload
        return jsonify(ok=ok, bucket=cc.stratus_bucket_name(), ms=round((time.perf_counter() - t0) * 1000.0, 1), error="" if ok else "Contenido distinto")
    except Exception as exc:
        return jsonify(ok=False, bucket=cc.stratus_bucket_name(), ms=round((time.perf_counter() - t0) * 1000.0, 1), error=str(exc))


@bp.post("/api/dian/dm/mantenimiento/cache/limpiar")
@auth.requiere("di-dash", "ver")
def dm_cache_limpiar():
    d = _deny("editar")
    if d:
        return d
    from routes.dian_bp import clear_tablero_cache
    LH.bump_version()
    cat._bump_ds()
    gest.invalidar_gestion()
    clear_tablero_cache()
    return jsonify(ok=True)


@bp.post("/api/dian/dm/mantenimiento/compactar-gestion")
@auth.requiere("di-dash", "ver")
def dm_compactar_gestion():
    d = _deny("editar")
    if d:
        return d
    return jsonify(**gest.compactar_gestion())


@bp.post("/api/dian/dm/mantenimiento/gc-stratus")
@auth.requiere("di-dash", "ver")
def dm_gc_stratus():
    d = _deny("editar")
    if d:
        return d
    borrados = LH.gc_stratus_obsoletos(min_age_sec=900)
    return jsonify(ok=True, borrados=borrados)


@bp.post("/api/dian/dm/mantenimiento/lock/liberar")
@auth.requiere("di-dash", "ver")
def dm_lock_liberar():
    d = _deny("editar")
    if d:
        return d
    j = request.get_json(silent=True) or {}
    key = str(j.get("recurso_key") or "").strip()
    if not key:
        return jsonify(error="Falta recurso_key"), 400
    n = lj.force_release_lock(key)
    return jsonify(ok=True, eliminados=n)


# ------------------------------------------------------------------ Asistente de Migración (dian.db / Stratus)
@bp.get("/api/dian/dm/migrar/stratus")
@auth.requiere("di-dash", "ver")
def dm_migrar_stratus_listar():
    d = _deny("ver")
    if d:
        return d
    prefix = (request.args.get("prefix") or "migracion/").strip().lstrip("/")
    objs = cc.stratus_list(prefix)
    archivos = []
    for o in objs:
        k = str(o.get("key") or "")
        if k.lower().endswith((".db", ".sqlite", ".sqlite3")):
            sz = int(o.get("size") or 0)
            archivos.append({"key": k, "bytes": sz, "tamano_mb": round(sz / 1048576.0, 2)})
    archivos.sort(key=lambda x: x["key"])
    return jsonify(ok=True, bucket=cc.stratus_bucket_name(), prefix=prefix, archivos=archivos)


@bp.post("/api/dian/dm/migrar/stratus/eliminar")
@auth.requiere("di-dash", "ver")
def dm_migrar_stratus_eliminar():
    d = _deny("editar")
    if d:
        return d
    j = request.get_json(silent=True) or {}
    sk = str(j.get("stratus_key") or "").strip().lstrip("/")
    if not sk.startswith("migracion/"):
        return jsonify(error="Solo se permite eliminar archivos dentro de migracion/"), 400
    cc.stratus_delete(sk)
    return jsonify(ok=True, stratus_key=sk)


@bp.post("/api/dian/dm/migrar/subir")
@auth.requiere("di-dash", "ver")
def dm_migrar_subir():
    d = _deny("cargar")
    if d:
        return d
    j = request.get_json(silent=True) or {}
    origen = str(request.form.get("origen") or j.get("origen") or ("upload" if "archivo" in request.files else "stratus")).strip()
    stratus_key = str(j.get("stratus_key") or "").strip().lstrip("/")
    temp_owned = False

    if origen == "local":
        info_l = _local_db_info()
        if not info_l["disponible"]:
            return jsonify(error="No se encontró datos/dian/dian.db local"), 404
        path = info_l["ruta"]
        nombre = os.path.basename(path)
    elif origen == "stratus":
        if not stratus_key:
            return jsonify(error="Indique la ruta del archivo .db en Stratus (ej. migracion/dian.db)"), 400
        try:
            raw = cc.stratus_get(stratus_key)
        except Exception as exc:
            return jsonify(error=f"No se pudo descargar '{stratus_key}' desde Stratus: {exc}"), 400
        fd, path = tempfile.mkstemp(prefix="lh_mig_", suffix=".db")
        os.close(fd)
        with open(path, "wb") as f:
            f.write(raw)
        temp_owned = True
        nombre = os.path.basename(stratus_key)
    else:
        f = request.files.get("archivo")
        if not f:
            return jsonify(error="Adjunte el archivo .db"), 400
        fd, path = tempfile.mkstemp(prefix="lh_mig_", suffix=".db")
        os.close(fd)
        f.save(path)
        temp_owned = True
        nombre = f.filename or "dian.db"

    try:
        insp = mig.inspeccionar_sqlite(path)
    except Exception as exc:
        if temp_owned:
            try:
                os.remove(path)
            except OSError:
                pass
        return jsonify(error=f"El archivo no es una base SQLite válida: {exc}"), 400

    token = uuid.uuid4().hex[:16]
    with _MIG_LOCK:
        # Limpiar sesiones viejas (> 2 horas)
        now_t = time.time()
        for k, v in list(_MIG_TOKENS.items()):
            if now_t - v.get("ts", 0) > 7200:
                if v.get("temp_owned") and os.path.isfile(v.get("path", "")):
                    try:
                        os.remove(v["path"])
                    except OSError:
                        pass
                _MIG_TOKENS.pop(k, None)
        _MIG_TOKENS[token] = {
            "path": path,
            "temp_owned": temp_owned,
            "origen": origen,
            "stratus_key": stratus_key,
            "nombre": nombre,
            "ts": now_t,
        }

    return jsonify(
        ok=True,
        mig_token=token,
        origen=origen,
        stratus_key=stratus_key,
        nombre=nombre,
        tamano_mb=round(os.path.getsize(path) / 1048576.0, 2),
        **insp,
    )


@bp.post("/api/dian/dm/migrar/analizar")
@auth.requiere("di-dash", "ver")
def dm_migrar_analizar():
    d = _deny("ver")
    if d:
        return d
    j = request.get_json(silent=True) or {}
    try:
        entry = _get_mig_entry(j.get("mig_token"))
    except ValueError as e:
        return jsonify(error=str(e)), 400
    res = mig.analizar_migracion(
        entry["path"],
        companias=j.get("companias"),
        incluir_catalogos=bool(j.get("incluir_catalogos", True)),
        modo_resultados=str(j.get("modo_resultados") or "migrar_db"),
        politica_existentes=str(j.get("politica_existentes") or "reemplazar"),
    )
    return jsonify(mig_token=j.get("mig_token"), **res)


@bp.post("/api/dian/dm/migrar/cuadrar")
@auth.requiere("di-dash", "ver")
def dm_migrar_cuadrar():
    d = _deny("ver")
    if d:
        return d
    j = request.get_json(silent=True) or {}
    try:
        entry = _get_mig_entry(j.get("mig_token"))
    except ValueError as e:
        return jsonify(error=str(e)), 400
    return jsonify(**mig.cuadrar_por_compania(entry["path"], companias=j.get("companias")))


@bp.post("/api/dian/dm/migrar/ejecutar")
@auth.requiere("di-dash", "ver")
def dm_migrar_ejecutar():
    d = _deny("cargar")
    if d:
        return d
    j = request.get_json(silent=True) or {}
    try:
        entry = _get_mig_entry(j.get("mig_token"))
    except ValueError as e:
        return jsonify(error=str(e)), 400

    db_path = entry["path"]
    companias = j.get("companias")
    incluir_catalogos = bool(j.get("incluir_catalogos", True))
    modo_resultados = str(j.get("modo_resultados") or "migrar_db")
    usuario = session["usuario"]

    def _work(cb):
        # La migración Lakehouse es una inicialización de reemplazo completo del archivo .db;
        # `companias` se usa para recalcular (si aplica) y acotar el cuadre mostrado en la UI.
        res = mig.migrar_desde_sqlite(
            db_path,
            incluir_catalogos=incluir_catalogos,
            usuario=usuario,
            progress_cb=lambda pct, msg: cb(min(92, pct), msg, {"fase": msg}),
            modo_resultados=modo_resultados,
        )
        if modo_resultados == "recalcular":
            cb(93, "Recalculando conciliaciones…", {"fase": "Recalculando conciliaciones…"})
            from modulos.dian import conciliador
            conciliador.ejecutar(companias or None, usuario)
        from routes.dian_bp import clear_tablero_cache
        clear_tablero_cache()
        cb(97, "Cuadrando SQLite vs Lakehouse…", {"fase": "Cuadrando SQLite vs Lakehouse…"})
        cuadre = mig.cuadrar_por_compania(db_path, companias=companias)
        pq = res.get("parquet") or {}
        ds = res.get("datastore") or {}
        return {
            "ok": True,
            "alcance_migracion": "reemplazo_completo",
            "fase": "Migración Lakehouse completada (reemplazo completo)",
            "elapsed_ms": res.get("elapsed_ms", 0),
            "particiones_obsoletas_limpiadas": int(res.get("particiones_obsoletas_limpiadas") or 0),
            "dian_escritas": int((pq.get("di_dian") or {}).get("filas") or 0),
            "aux_escritas": int((pq.get("di_aux") or {}).get("filas") or 0),
            "gestion_escritas": int((pq.get("di_gestion_base") or {}).get("filas") or 0),
            "gestion_huerfanas": 0,
            "manual_escritas": int(ds.get("lh_manual") or 0),
            "cuadre": cuadre,
        }

    jid = lj.lanzar_job_async("migrar_db", usuario, _work, "Error en la migración Lakehouse")
    return jsonify(ok=True, job_id=jid, estado="En proceso"), 202


@bp.post("/api/dian/dm/migrar/subir-y-ejecutar")
@auth.requiere("di-dash", "ver")
def dm_migrar_db():
    """Atajo síncrono directo (multipart archivo=@dian.db) para CLI/cURL."""
    d = _deny("cargar")
    if d:
        return d
    f = request.files.get("archivo")
    if not f:
        return jsonify(error="Adjunte el archivo dian.db"), 400
    fd, tmp_path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    f.save(tmp_path)
    usuario = session["usuario"]
    try:
        res = mig.migrar_desde_sqlite(tmp_path, usuario=usuario)
        from routes.dian_bp import clear_tablero_cache
        clear_tablero_cache()
        cuadre = mig.cuadrar_contra_sqlite(tmp_path)
        return jsonify(**res, cuadre=cuadre)
    finally:
        try:
            os.remove(tmp_path)
        except OSError:
            pass
