"""Blueprint de autenticación, administración de usuarios y stubs del portal principal."""
import os
import time

from flask import Blueprint, g, jsonify, request, session

from config import auth
from core import catalyst_client as cc

bp = Blueprint("auth_bp", __name__)


@bp.post("/api/login")
def login():
    if cc.is_catalyst_mode():
        return jsonify(error="Use el inicio de sesión nativo de Catalyst."), 410
    d = request.get_json(force=True)
    u = auth.verificar(d.get("usuario", "").strip().lower(), d.get("clave", ""))
    if not u:
        return jsonify(error="Usuario o contraseña incorrectos"), 401
    session.clear()
    session.permanent = False
    session["usuario"] = d["usuario"].strip().lower()
    session["dia"] = time.strftime("%Y-%m-%d")
    return jsonify(ok=True)


@bp.post("/api/logout")
def logout():
    session.clear()
    return jsonify(ok=True)


@bp.get("/api/me")
def me():
    err = getattr(g, "_ws_auth_error", None)
    if err:
        return jsonify(error=err[1]), err[0]
    u = auth.usuario_actual()
    if not u or not u.get("activo"):
        return jsonify(error="Sesión no iniciada"), 401
    correo = u.get("correo") or session.get("usuario") or ""
    prefijo = u.get("prefijo") or auth.extraer_identidad(correo)[1]
    mods = {m: (u["rol"] == "admin" or auth.resuelve(u["permisos"], m, "ver")) for m in auth.MODULOS}
    perm = {m: list(auth.ACCIONES) for m in auth.MODULOS} if u["rol"] == "admin" else u["permisos"]
    return jsonify(
        usuario=correo, correo=correo, prefijo=prefijo, nombre=u["nombre"], rol=u["rol"],
        cargo=u.get("cargo", ""), vistas=auth.vistas_de(u.get("cargo", "")),
        modulos=mods, permisos=perm, padres=auth.PADRE,
        area=u.get("area") or auth.area_principal(u),
        areas=u.get("areas") or auth.areas_de(u),
        catalogo_areas=auth.AREAS, area_de=auth.AREA_DE,
    )


@bp.get("/api/usuarios")
@auth.requiere("usuarios", "ver")
def usu_lista():
    us = auth.listar_catalyst() if cc.is_catalyst_mode() else auth.listar()
    return jsonify(
        usuarios=us, arbol=auth.arbol(), acciones=auth.ACCIONES, areas=auth.AREAS,
        area_de=auth.AREA_DE, cargos=[], niveles=auth.NIVELES, perfiles={}, seguibles=auth.SEGUIBLES,
    )


@bp.post("/api/usuarios")
@auth.requiere("usuarios", "crear")
def usu_crear():
    d = request.get_json(silent=True) or {}
    email = (d.get("email") or d.get("usuario") or "").strip().lower()
    if not cc.is_catalyst_mode():
        try:
            auth.guardar_usuario(email, d.get("nombre", ""), d.get("rol", "usuario"), d.get("permisos", {}), True, d.get("clave"), d.get("cargo", ""), d.get("seguir"), d.get("area"))
            return jsonify(ok=True)
        except ValueError as e:
            return jsonify(error=str(e)), 400
    try:
        if cc.ws_usuario_obtener(email):
            return jsonify(error=f"El usuario {email} ya está registrado en WorkSpace"), 400
        u = auth.guardar_usuario_catalyst(email, d.get("nombre", ""), d.get("rol", "usuario"), d.get("permisos", {}), True, d.get("cargo", ""), d.get("area"), actor_email=session.get("usuario", ""))
        invitado = False
        aviso = "Usuario habilitado en WorkSpace. Si aún no tiene cuenta en Catalyst, invítalo desde Catalyst Console → User Management."
        if os.environ.get("CATALYST_AUTO_INVITE", "").strip().lower() in ("1", "true", "si"):
            inv = cc.invite_catalyst_user(email, u.get("nombre", ""))
            invitado = bool(inv.get("invited"))
            if invitado:
                aviso = "Usuario creado y se envió invitación de Catalyst por correo."
        return jsonify(ok=True, usuario=u, invitado_catalyst=invitado, aviso=aviso)
    except ValueError as e:
        return jsonify(error=str(e)), 400


@bp.put("/api/usuarios/<path:usuario>")
@auth.requiere("usuarios", "editar")
def usu_editar(usuario):
    d = request.get_json(silent=True) or {}
    if not cc.is_catalyst_mode():
        try:
            auth.cambiar(usuario.strip().lower(), **d)
            return jsonify(ok=True)
        except KeyError:
            return jsonify(error="Usuario no encontrado"), 404
        except ValueError as e:
            return jsonify(error=str(e)), 400
    try:
        u = auth.cambiar_catalyst(usuario, actor_email=session.get("usuario", ""), **d)
        return jsonify(ok=True, usuario=u)
    except KeyError:
        return jsonify(error="Usuario no encontrado"), 404
    except ValueError as e:
        return jsonify(error=str(e)), 400


# Stubs transversales del portal
@bp.get("/api/novedades")
@auth.requiere("sesion")
def nov_lista():
    return jsonify(novedades=[])


@bp.get("/api/notificaciones")
@auth.requiere("sesion")
def notif_lista():
    return jsonify(grupos=[], total=0)


@bp.post("/api/notificaciones/leidas")
@auth.requiere("sesion")
def notif_leidas():
    return jsonify(ok=True)


@bp.get("/api/inicio/tramites")
@auth.requiere("sesion")
def ini_tramites():
    return jsonify(aprobar=[], en_curso=[], seguimiento=[])


@bp.get("/api/calendario")
@auth.requiere("sesion")
def cal_lista():
    return jsonify(eventos=[], festivos=[], vencidas=[], usuarios={}, repetir={}, tipos={}, acciones={}, yo=session["usuario"], admin=False)


@bp.get("/api/proyectos/mis-pasos")
@auth.requiere("sesion")
def pry_mis_pasos():
    return jsonify(pasos=[], estados=[])
