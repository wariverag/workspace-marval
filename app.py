"""MARVAL | WorkSpace — Versión Catalyst Lakehouse (AppSail + Stratus Parquet + DuckDB + Data Store ligero)."""
import gzip
import hashlib
import os
import re
import secrets
import sys
import time

BASE = os.path.dirname(os.path.abspath(__file__))
if sys.platform != "win32":
    _vlinux = os.path.join(BASE, "vendor_linux")
    if os.path.isdir(_vlinux) and _vlinux not in sys.path:
        sys.path.insert(0, _vlinux)

os.environ.setdefault("WORKSPACE_BACKEND", "lakehouse")
os.environ.setdefault("MARVAL_LAKEHOUSE_MODE", "catalyst")
os.environ.setdefault("ZOHO_CATALYST_ZCQL_PARSER", "V2")

from flask import Flask, g, jsonify, request, session
from werkzeug.exceptions import HTTPException

from config import auth
from core import catalyst_client as cc
from modulos.dian.schema import verificar_esquema
from routes.auth_bp import bp as auth_bp
from routes.dian_bp import bp as dian_bp
from routes.dm_bp import bp as dm_bp

app = Flask(__name__, static_folder="static", template_folder="templates")
app.config["MAX_CONTENT_LENGTH"] = int(os.environ.get("MARVAL_MAX_UPLOAD_MB", "200")) * 1024 * 1024
app.secret_key = os.environ.get("FLASK_SECRET_KEY", "").strip() or secrets.token_hex(32)
app.config.update(
    SESSION_COOKIE_NAME="marval_session",
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
)

_RUTAS_PUBLICAS_API = {"/api/health", "/api/version", "/api/logout"}
if os.environ.get("MARVAL_SCHEMA_PUBLICO", "").strip().lower() in ("1", "true", "si"):
    _RUTAS_PUBLICAS_API.add("/api/dian/dev/check_schema")

_AUTH_TTL = int(os.environ.get("MARVAL_AUTH_TTL", "60") or 60)


def _version() -> str:
    try:
        with open(os.path.join(BASE, "ACTUALIZACION.txt"), encoding="utf-8") as f:
            m = re.search(r"ACTUALIZACI[ÓO]N\s+([\d.]+)", f.readline())
            return f"{m.group(1)}-lakehouse" if m else "lakehouse-dev"
    except Exception:
        return "lakehouse-dev"


VERSION = _version()


def _huella_catalyst() -> str:
    partes = sorted(f"{k}={v}" for k, v in request.cookies.items() if k != app.config["SESSION_COOKIE_NAME"])
    auth_h = request.headers.get("Authorization") or ""
    if not partes and not auth_h:
        return ""
    return hashlib.sha256(("|".join(partes) + "#" + auth_h).encode("utf-8")).hexdigest()[:32]


@app.before_request
def _antes_de_peticion():
    if not request.path.startswith("/api/"):
        return
    if cc.perf_enabled():
        g._perf_t0 = time.perf_counter()
        g._perf_s0 = cc.perf_snapshot()
    cc.reset_sdk_thread_state()
    cc.init_request_app()
    if not cc.is_catalyst_mode() or request.path in _RUTAS_PUBLICAS_API:
        return
    huella = _huella_catalyst()
    if (
        _AUTH_TTL > 0 and huella
        and session.get("auth_huella") == huella
        and time.time() - float(session.get("auth_ts") or 0) < _AUTH_TTL
        and session.get("usuario")
    ):
        cu = {
            "email_id": session["usuario"],
            "user_id": session.get("catalyst_user_id") or "",
            "status": "ACTIVE",
            "role_details": {"role_name": session.get("catalyst_rol") or ""},
        }
    else:
        cu = cc.get_current_catalyst_user()
        if cu and huella:
            session["auth_huella"] = huella
            session["auth_ts"] = time.time()
            session["catalyst_rol"] = str(((cu.get("role_details") or {}).get("role_name")) or "")
    if not cu:
        session.clear()
        g._ws_auth_error = (401, "Sesión no iniciada")
        return
    correo_cat = str(cu.get("email_id") or "").strip().lower()
    es_nuevo = session.get("usuario") != correo_cat
    u, estado, msg = auth.resolver_usuario_catalyst(cu, registrar_ingreso=es_nuevo)
    if u is None:
        session.clear()
        g._ws_auth_error = (401 if estado == "sin_sesion" else 403, msg)
        return
    g.ws_user = u
    session.permanent = False
    session["usuario"] = u["correo"]
    session["correo"] = u["correo"]
    session["prefijo"] = u["prefijo"]
    session["catalyst_user_id"] = str(cu.get("user_id") or "")
    session["dia"] = time.strftime("%Y-%m-%d")


@app.after_request
def _despues_de_peticion(resp):
    if request.path.startswith("/api/") and hasattr(g, "_perf_t0"):
        dt_ms = round((time.perf_counter() - g._perf_t0) * 1000.0, 1)
        diff = cc.perf_diff(g._perf_s0, cc.perf_snapshot())
        n_rem = sum(v[0] for v in diff.values())
        parts = [f"total;dur={dt_ms}"] + [f"{k};dur={ms};desc=\"n={n}\"" for k, (n, ms) in diff.items()]
        resp.headers["Server-Timing"] = ", ".join(parts)
        if cc.perf_enabled():
            print(f"[PERF] {request.method} {request.path} {resp.status_code} {dt_ms:.0f}ms remotas={n_rem} {diff} rss_mb={cc.rss_mb()}", flush=True)
    return resp


# ---- Index HTML cacheado en memoria con gzip + ETag
_IDX_CACHE = {"raw": None, "gz": None, "etag": None}


def _cargar_index():
    if _IDX_CACHE["raw"] is None:
        with open(os.path.join(BASE, "templates", "index.html"), "rb") as f:
            raw = f.read()
        _IDX_CACHE["raw"] = raw
        _IDX_CACHE["gz"] = gzip.compress(raw, compresslevel=6)
        _IDX_CACHE["etag"] = f'W/"{hashlib.sha1(raw).hexdigest()[:16]}"'
    return _IDX_CACHE


@app.get("/")
@app.get("/login")
@app.get("/index.html")
@app.get("/app")
@app.get("/app/")
@app.get("/app/index.html")
def inicio():
    idx = _cargar_index()
    if request.headers.get("If-None-Match") == idx["etag"]:
        return ("", 304, {"ETag": idx["etag"], "Cache-Control": "no-cache"})
    accept_gz = "gzip" in (request.headers.get("Accept-Encoding") or "").lower()
    body = idx["gz"] if accept_gz else idx["raw"]
    headers = {"Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-cache", "ETag": idx["etag"], "Vary": "Accept-Encoding"}
    if accept_gz:
        headers["Content-Encoding"] = "gzip"
    return (body, 200, headers)


@app.get("/api/health")
def health():
    return jsonify(ok=True, backend="lakehouse", mode=os.environ.get("MARVAL_LAKEHOUSE_MODE", "catalyst"), version=VERSION)


@app.get("/api/version")
def version():
    return jsonify(version=VERSION, en_disco=_version(), reiniciar=False)


@app.get("/api/dian/dev/check_schema")
def di_dev_check_schema():
    if request.path not in _RUTAS_PUBLICAS_API:
        err = getattr(g, "_ws_auth_error", None)
        if err:
            return jsonify(error=err[1]), err[0]
        u = auth.usuario_actual()
        if not u or u.get("rol") != "admin":
            return jsonify(error="Solo administradores"), 403
    return jsonify(**verificar_esquema())


@app.errorhandler(Exception)
def _error(e):
    if isinstance(e, HTTPException):
        return (jsonify(error=e.description), e.code) if request.path.startswith("/api/") else e
    return jsonify(error=f"Error interno: {e}"), 500


app.register_blueprint(auth_bp)
app.register_blueprint(dian_bp)
app.register_blueprint(dm_bp)


if __name__ == "__main__":
    port = int(os.environ.get("X_ZOHO_CATALYST_LISTEN_PORT") or os.environ.get("PORT") or 9000)
    try:
        from waitress import serve
        serve(app, host="0.0.0.0", port=port, threads=8)
    except ImportError:
        app.run(host="0.0.0.0", port=port, threaded=True)
