"""Blueprint del módulo Operación Contable › Ingresos vs DIAN (contrato 100% compatible con index.html)."""
import gzip
import io
import json
import os
import threading
import time
from collections import defaultdict

from flask import Blueprint, Response, jsonify, request, session

from config import auth
from core import catalyst_client as cc
from core import locks_jobs as lj
from core.excel_utils import MIME_XLSX, respuesta_adjunto
from modulos.dian import catalogos as cat
from modulos.dian import ingresos as dim
from modulos.dian.schema import LH

bp = Blueprint("dian_bp", __name__)

_DI_CARGA = {"dian": "di-fdian", "prov": "di-fprov", "erp": "di-ferp", "aux": "di-faux"}
_DI_REP = {"facturas": "di-rfac", "sin": "di-rsin", "prov": "di-rprov", "resumen": "di-rres"}
_DI_PAR = {"usuarios": "di-usu", "companias": "di-cia", "puc": "di-puc", "fiscal": "di-fis", "conceptos": "di-con", "reglas": "di-reg"}

_TAB_LOCK = threading.Lock()
_TAB_CACHE = {}       # key -> (firma, raw_bytes, gz_bytes, touched_at)
_TAB_INFLIGHT = {}    # key -> {"event": Event, "firma": str, "raw": bytes|None, "gz": bytes|None, "err": Exception|None}
_TAB_CACHE_MAX = 16
_TAB_ASYNC_WAIT_SEC = 20.0


def clear_tablero_cache() -> None:
    with _TAB_LOCK:
        _TAB_CACHE.clear()


def _tab_http_response(raw: bytes, gz: bytes) -> Response:
    ae = (request.headers.get("Accept-Encoding") or "").lower()
    if "gzip" in ae and len(gz) < len(raw):
        resp = Response(gz, status=200, mimetype="application/json")
        resp.headers["Content-Encoding"] = "gzip"
        resp.headers["Vary"] = "Accept-Encoding"
        return resp
    resp = Response(raw, status=200, mimetype="application/json")
    resp.headers["Vary"] = "Accept-Encoding"
    return resp


def _rs(fn, *a, **kw):
    try:
        return jsonify(**fn(*a, **kw))
    except ValueError as e:
        return jsonify(error=str(e)), 400


def _con_job_activo(payload: dict) -> dict:
    try:
        payload["job_activo"] = lj.get_active_job("ejecutar")
    except Exception:
        payload["job_activo"] = None
    return payload


@bp.get("/api/dian")
@auth.requiere("di-dash", "ver")
def di_tablero():
    a = request.args
    mes_arg = a.get("mes") or None
    area_arg = a.get("area") or ""
    comp_arg = a.get("compania") or ""
    lib_arg = a.get("libro") or ""
    async_mode = str(a.get("async") or "").strip() in ("1", "true", "si")

    cat.iniciar()
    firma = LH.firma_estado()
    scope = os.environ.get("MARVAL_LOCAL_DATA_DIR", "") if not cc.is_catalyst_mode() else ""
    key = (scope, mes_arg or "", area_arg, comp_arg, lib_arg)

    with _TAB_LOCK:
        hit = _TAB_CACHE.get(key)
        if hit is not None and hit[0] == firma:
            _TAB_CACHE[key] = (hit[0], hit[1], hit[2], time.monotonic())
            return _tab_http_response(hit[1], hit[2])
        inf = _TAB_INFLIGHT.get(key)
        if inf is not None and inf["firma"] == firma:
            is_leader = False
        else:
            inf = {"event": threading.Event(), "firma": firma, "raw": None, "gz": None, "err": None}
            _TAB_INFLIGHT[key] = inf
            is_leader = True

    def _compute(headers_snap):
        try:
            if headers_snap is not None:
                cc.ensure_thread_app(headers_snap)
            data = dim.tablero(mes_arg, area_arg, comp_arg, lib_arg)
            raw = json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            gz = gzip.compress(raw, compresslevel=5)
            firma_post = LH.firma_estado(headers_snapshot=headers_snap)
            with _TAB_LOCK:
                inf["raw"] = raw
                inf["gz"] = gz
                if firma_post == firma:
                    _TAB_CACHE[key] = (firma_post, raw, gz, time.monotonic())
                    while len(_TAB_CACHE) > _TAB_CACHE_MAX:
                        oldest = min(_TAB_CACHE.items(), key=lambda kv: kv[1][3])[0]
                        _TAB_CACHE.pop(oldest, None)
        except Exception as exc:
            inf["err"] = exc
        finally:
            with _TAB_LOCK:
                if _TAB_INFLIGHT.get(key) is inf:
                    _TAB_INFLIGHT.pop(key, None)
            inf["event"].set()

    if async_mode:
        if is_leader:
            headers_snap = cc.capture_request_headers()
            threading.Thread(target=_compute, args=(headers_snap,), daemon=True).start()
        if not inf["event"].wait(timeout=_TAB_ASYNC_WAIT_SEC):
            return jsonify(pendiente=True, reintentar_ms=1500), 202
    else:
        if is_leader:
            _compute(None)
        else:
            if not inf["event"].wait(timeout=60.0):
                return _rs(dim.tablero, mes_arg, area_arg, comp_arg, lib_arg)

    if inf["err"] is not None:
        if isinstance(inf["err"], ValueError):
            return jsonify(error=str(inf["err"])), 400
        raise inf["err"]
    return _tab_http_response(inf["raw"], inf["gz"])


@bp.get("/api/dian/cuenta")
@auth.requiere("di-dash", "ver")
def di_cuenta():
    a = request.args
    cuentas = [x for x in (a.get("cuentas") or "").split(",") if x] or a.getlist("cta")
    return _rs(
        dim.movimientos_cuenta, a.get("mes") or "", a.get("area") or "", a.get("compania") or "",
        a.get("nombre") or "", cuentas, a.get("clase") or "", a.get("libro") or "", a.get("codigo") or "",
    )


@bp.get("/api/dian/job/<job_id>")
@auth.requiere("sesion", "ver")
def di_job_status(job_id):
    if not (auth.permitido("di-dash", "ver") or auth.permitido("di-conc", "ver")):
        return jsonify(error="Sin permiso"), 403
    j = lj.get_job(job_id)
    if not j:
        return jsonify(error="Trabajo no encontrado"), 404
    return jsonify(**j)


@bp.get("/api/dian/reporte/<tipo>")
@auth.requiere("di-dash", "ver")
def di_reporte(tipo):
    if tipo not in _DI_REP:
        return jsonify(error="No existe"), 404
    if not auth.permitido(_DI_REP[tipo], "ver"):
        return jsonify(error="Sin permiso"), 403
    a = request.args
    return _rs(dim.reporte, tipo, a.get("mes") or "", a.get("compania") or "", a.get("area") or "")


@bp.get("/api/dian/reporte/<tipo>/excel")
@auth.requiere("di-dash", "ver")
def di_reporte_excel(tipo):
    if tipo not in _DI_REP:
        return jsonify(error="No existe"), 404
    if not auth.permitido(_DI_REP[tipo], "descargar"):
        return jsonify(error="Sin permiso"), 403
    a = request.args
    n, b = dim.excel(tipo, a.get("mes") or "", a.get("compania") or "", a.get("area") or "")
    return respuesta_adjunto(n, b, MIME_XLSX)


def _bal_args():
    a = request.args
    return {
        "fecha_desde": a.get("fecha_desde") or "", "fecha_hasta": a.get("fecha_hasta") or "",
        "nivel_desde": a.get("nivel_desde") or "Clase", "nivel_hasta": a.get("nivel_hasta") or "Tercero",
        "cuenta_desde": a.get("cuenta_desde") or "", "cuenta_hasta": a.get("cuenta_hasta") or "",
        "libro": a.get("libro") or "", "codigo": a.get("codigo") or "",
    }


@bp.get("/api/dian/balance")
@auth.requiere("di-rbal", "ver")
def di_balance():
    return _rs(dim.balance_prueba, **_bal_args())


@bp.get("/api/dian/balance/excel")
@auth.requiere("di-rbal", "descargar")
def di_balance_excel():
    try:
        n, b = dim.balance_excel(**_bal_args())
        return respuesta_adjunto(n, b, MIME_XLSX)
    except ValueError as e:
        return jsonify(error=str(e)), 400


def _cfe_args():
    a = request.args
    return {"unidad": a.get("unidad") or "", "fecha_desde": a.get("fecha_desde") or "", "fecha_hasta": a.get("fecha_hasta") or "", "libro": a.get("libro") or ""}


@bp.get("/api/dian/conc_fe")
@auth.requiere("di-rcfe", "ver")
def di_conc_fe():
    return _rs(dim.conciliacion_fe, **_cfe_args())


@bp.get("/api/dian/conc_fe/excel")
@auth.requiere("di-rcfe", "descargar")
def di_conc_fe_excel():
    try:
        n, b = dim.conciliacion_fe_excel(**_cfe_args())
        return respuesta_adjunto(n, b, MIME_XLSX)
    except ValueError as e:
        return jsonify(error=str(e)), 400


@bp.post("/api/dian/conc_fe/ajuste")
@auth.requiere("di-rcfe", "editar")
def di_conc_fe_ajuste():
    j = request.get_json(silent=True) or {}
    return _rs(
        dim.guardar_ajuste_fe, j.get("unidad") or "", j.get("periodo") or "|", j.get("compania") or "",
        j.get("cuenta") or "", j.get("aumento") or 0, j.get("ajuste") or 0, j.get("observacion") or "", session["usuario"],
    )


@bp.get("/api/dian/cargas/<tipo>")
@auth.requiere("di-dash", "ver")
def di_cargas(tipo):
    if tipo not in _DI_CARGA:
        return jsonify(error="No existe"), 404
    if not auth.permitido(_DI_CARGA[tipo], "ver"):
        return jsonify(error="Sin permiso"), 403
    return _rs(dim.cargas, tipo)


@bp.post("/api/dian/importar/<tipo>")
@auth.requiere("di-dash", "ver")
def di_importar(tipo):
    if tipo not in _DI_CARGA:
        return jsonify(error="No existe"), 404
    if not auth.permitido(_DI_CARGA[tipo], "cargar"):
        return jsonify(error="Sin permiso"), 403
    raw_files = request.files.getlist("archivos") or request.files.getlist("archivo")
    fs = [f for f in raw_files if f and f.filename]
    if not fs:
        return jsonify(error="Adjunte al menos un archivo"), 400
    archivos = []
    for f in fs:
        archivos.append((f.filename, f.read()))
        try:
            f.close()
        except Exception:
            pass
    usuario = session["usuario"]
    if not cc.is_catalyst_mode():
        return _rs(dim.importar, tipo, archivos, usuario)

    def _work_import(cb):
        try:
            res = dim.importar(tipo, archivos, usuario, progress_cb=cb)
            cid = (res.get("carga") or {}).get("id")
            return {"carga": {"id": cid}}
        finally:
            archivos.clear()

    jid = lj.lanzar_job_async(f"importar:{tipo}", usuario, _work_import, "Error importando archivo")
    return jsonify(job_id=jid, estado="En proceso"), 202


@bp.post("/api/dian/carga/<cid>/<accion>")
@auth.requiere("di-dash", "ver")
def di_carga_acc(cid, accion):
    try:
        t = dim.detalle_carga(cid)["tipo"]
    except ValueError as e:
        return jsonify(error=str(e)), 404
    req_acc = {"publicar": "publicar", "descartar": "cargar", "eliminar": "eliminar"}.get(accion)
    if not req_acc:
        return jsonify(error="Acción no válida"), 400
    if not auth.permitido(_DI_CARGA[t], req_acc):
        return jsonify(error="Sin permiso"), 403
    if accion == "eliminar":
        return _rs(dim.eliminar_carga, cid, session["usuario"])
    if accion == "descartar":
        return _rs(dim.descartar, cid)
    return _rs(dim.publicar, cid, session["usuario"])


@bp.get("/api/dian/carga/<cid>/excel")
@auth.requiere("di-dash", "ver")
def di_carga_excel(cid):
    try:
        t = dim.detalle_carga(cid)["tipo"]
    except ValueError as e:
        return jsonify(error=str(e)), 404
    if not auth.permitido(_DI_CARGA[t], "ver"):
        return jsonify(error="Sin permiso"), 403
    n, b = dim.excel_carga(cid, request.args.get("q") or "")
    return respuesta_adjunto(n, b, MIME_XLSX)


@bp.get("/api/dian/carga/<cid>/filas")
@auth.requiere("di-dash", "ver")
def di_carga_filas(cid):
    try:
        t = dim.detalle_carga(cid)["tipo"]
    except ValueError as e:
        return jsonify(error=str(e)), 404
    if not auth.permitido(_DI_CARGA[t], "ver"):
        return jsonify(error="Sin permiso"), 403
    a = request.args
    return _rs(dim.filas_carga, cid, a.get("pagina") or 1, a.get("q") or "")


@bp.get("/api/dian/conciliaciones")
@auth.requiere("di-conc", "ver")
def di_conc():
    return jsonify(**_con_job_activo(dim.conciliaciones(request.args.get("mes") or "")))


@bp.get("/api/dian/ejecutar/activo")
@auth.requiere("di-conc", "ver")
def di_ejecutar_activo():
    return jsonify(job=lj.get_active_job("ejecutar"))


@bp.post("/api/dian/ejecutar")
@auth.requiere("di-conc", "procesar")
def di_ejecutar():
    j = request.get_json(silent=True) or {}
    companias = j.get("companias") or None
    reglas = j.get("reglas")
    margen = j.get("margen") or 0
    usuario = session["usuario"]
    if not cc.is_catalyst_mode():
        return _rs(dim.ejecutar, companias, usuario, reglas, margen)
    from modulos.dian.motor import REGLAS_DEF
    rg = [k for k in (reglas if reglas is not None else REGLAS_DEF) if k in REGLAS_DEF]
    if not rg:
        return jsonify(error="Escoja al menos una condición del conciliador"), 400
    act = lj.get_active_job("ejecutar")
    if act:
        return jsonify(error="Ya hay una conciliación en curso.", job_id=act["job_id"], job=act), 409

    def _work(cb):
        jid_cb = getattr(cb, "job_id", "") or ""
        oid = f"job:{jid_cb}" if jid_cb else None
        res = dim.ejecutar(companias, usuario, reglas, margen, progress_cb=cb, owner_job_id=oid)
        compact = [{"compania": x.get("compania"), "Facturado": x.get("Facturado", 0), "por_regla": x.get("por_regla", {})} for x in (res.get("companias") or [])]
        return {"etapa": "Conciliación completada", "companias": compact}

    jid = lj.lanzar_job_async("ejecutar", usuario, _work, "El conciliador no terminó")
    return jsonify(job_id=jid, estado="En proceso"), 202


@bp.get("/api/dian/compania/<comp>")
@auth.requiere("di-conc", "ver")
def di_comp(comp):
    return jsonify(**_con_job_activo(dim.detalle_compania(comp, request.args.get("mes") or "")))


@bp.post("/api/dian/manual")
@auth.requiere("di-conc", "editar")
def di_manual():
    j = request.get_json(silent=True) or {}
    return _rs(dim.cruce_manual, j.get("compania"), j.get("factura"), j.get("ids"), session["usuario"], j.get("observacion") or "", bool(j.get("factor")))


@bp.post("/api/dian/quitar_propuestas")
@auth.requiere("di-conc", "editar")
def di_quitar_propuestas():
    j = request.get_json(silent=True) or {}
    return _rs(dim.quitar_propuestas, j.get("compania"), session["usuario"])


@bp.post("/api/dian/manual/deshacer")
@auth.requiere("di-conc", "editar")
def di_deshacer_manual():
    j = request.get_json(silent=True) or {}
    return _rs(dim.deshacer_manual, j.get("compania"), j.get("factura"), session["usuario"])


@bp.post("/api/dian/gestion")
@auth.requiere("di-dash", "editar")
def di_gestion():
    j = request.get_json(silent=True) or {}
    return _rs(dim.gestion, j.get("compania"), j.get("tipo"), j.get("claves"), j.get("texto"), session["usuario"], j.get("causal") or "", j.get("concepto") or "")


@bp.get("/api/dian/gnf")
@auth.requiere("di-gnf", "ver")
def di_gnf():
    a = request.args
    return _rs(dim.gestion_nf, a.get("mes") or "*", a.get("compania") or "", a.get("area") or "")


@bp.get("/api/dian/gnf/excel")
@auth.requiere("di-gnf", "descargar")
def di_gnf_excel():
    a = request.args
    n, b = dim.gnf_excel(a.get("mes") or "*", a.get("compania") or "", a.get("area") or "")
    return respuesta_adjunto(n, b, MIME_XLSX)


@bp.post("/api/dian/gnf/gestion")
@auth.requiere("di-gnf", "editar")
def di_gnf_gestion():
    j = request.get_json(silent=True) or {}
    P = defaultdict(list)
    por_comp = j.get("por_compania")
    if isinstance(por_comp, dict) and por_comp:
        for c, ids in por_comp.items():
            if c and ids:
                P[c].extend(ids)
    else:
        for x in j.get("items") or []:
            if isinstance(x, dict) and x.get("compania") and x.get("id"):
                P[x["compania"]].append(x["id"])
    if not P:
        return jsonify(error="Seleccione al menos un movimiento"), 400
    try:
        n = sum(dim.gestion(c, "mov", ids, j.get("texto") or "", session["usuario"], "", j.get("concepto") or "")["n"] for c, ids in P.items())
        return jsonify(ok=True, n=n)
    except ValueError as e:
        return jsonify(error=str(e)), 400


@bp.post("/api/dian/gnf/importar")
@auth.requiere("di-gnf", "editar")
def di_gnf_importar():
    f = request.files.get("archivo")
    if not f:
        return jsonify(error="Adjunte el Excel"), 400
    return _rs(dim.gnf_importar, io.BytesIO(f.read()), session["usuario"])


@bp.post("/api/dian/usuario_mov")
@auth.requiere("di-dash", "editar")
def di_usuario_mov():
    j = request.get_json(silent=True) or {}
    return _rs(dim.asignar_usuario, j.get("ids"), j.get("usuario") or "", session["usuario"])


@bp.get("/api/dian/param/<tabla>")
@auth.requiere("di-dash", "ver")
def di_param(tabla):
    if tabla not in _DI_PAR:
        return jsonify(error="No existe"), 404
    fn = {"usuarios": dim.usuarios, "companias": dim.companias, "puc": dim.puc, "fiscal": dim.fiscal, "conceptos": dim.conceptos, "reglas": lambda: {"reglas": dim.reglas()}}[tabla]
    return jsonify(**fn())


@bp.put("/api/dian/param/<tabla>")
@auth.requiere("di-dash", "ver")
def di_param_guardar(tabla):
    if tabla not in _DI_PAR:
        return jsonify(error="No existe"), 404
    if not auth.permitido(_DI_PAR[tabla], "editar"):
        return jsonify(error="Sin permiso"), 403
    j = request.get_json(silent=True) or {}
    if tabla == "reglas":
        return _rs(dim.guardar_reglas, j, session["usuario"])
    fn = {"usuarios": dim.guardar_usuarios, "puc": dim.guardar_puc, "fiscal": dim.guardar_fiscal, "conceptos": dim.guardar_conceptos}.get(tabla, dim.guardar_companias)
    return _rs(fn, j.get("filas"), session["usuario"])


@bp.post("/api/dian/param/<tabla>/leer")
@auth.requiere("di-dash", "ver")
def di_param_leer(tabla):
    if tabla not in ("usuarios", "companias", "puc"):
        return jsonify(error="No existe"), 404
    if not auth.permitido(_DI_PAR[tabla], "editar"):
        return jsonify(error="Sin permiso"), 403
    f = request.files.get("archivo")
    if not f:
        return jsonify(error="Adjunte el archivo"), 400
    return _rs(dim.leer_param, tabla, io.BytesIO(f.read()), f.filename)


@bp.get("/api/dian/param/<tabla>/plantilla")
@auth.requiere("di-dash", "ver")
def di_param_plantilla(tabla):
    if tabla not in ("usuarios", "companias", "puc"):
        return jsonify(error="No existe"), 404
    n, b = dim.plantilla_param(tabla)
    return respuesta_adjunto(n, b, MIME_XLSX)
