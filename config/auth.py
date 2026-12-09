"""Usuarios, roles y permisos de MARVAL (arquitectura adaptada de Genesis, sin sus datos)."""
import json, os, re, threading
from functools import wraps
from flask import g, has_request_context, session, jsonify
from werkzeug.security import generate_password_hash, check_password_hash

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
from config import rutas as _rutas
ARCHIVO = _rutas.ruta("sistema", "usuarios.json")
_lock = threading.Lock()
MODULOS = ["contables"]

# 6.18.0 · Áreas del WorkSpace. Cada área agrupa módulos del árbol de permisos; Administración (usuarios, cargos, copias) y
# Soporte quedan FUERA de las áreas (transversales). Lo común (Inicio, Actividades, Calendario, Ayuda, botón Soporte) lo ve
# todo usuario desde cualquier área. Un usuario tiene un área principal y entra a las áreas donde tenga al menos un permiso:
# acceder a una parte de otra área es darle permiso en ese nodo (misma herencia de siempre).
AREAS = [{"id": "cartera", "nombre": "Cartera", "icono": "cash",
          "descripcion": "Recaudo, gestión de recursos, conciliaciones, contables y reportes de cartera.",
          "modulos": ["contables"]}]
TRANSVERSALES = ["admin", "sop"]
AREA_DE = {m: a["id"] for a in AREAS for m in a["modulos"]}
ACCIONES = ["ver", "crear", "editar", "eliminar", "procesar", "publicar", "exportar", "imprimir", "cargar", "descargar"]

# Árbol de permisos: módulo > submódulo > … (los id coinciden con las rutas del portal). Cada nodo tiene las acciones que aplican.
# Regla: un nodo sin permisos propios HEREDA los del más cercano hacia arriba que sí los tenga; así lo de siempre (por módulo)
# sigue igual, y se puede afinar un submódulo o una pantalla (sus botones) sin tocar el resto.
_T = ACCIONES
_CARGA = ["ver", "cargar", "editar", "publicar", "eliminar", "descargar"]
ARBOL = [
 ("recaudo", None, "Recaudo", _T),
   ("rc-seg", "recaudo", "Histórico", ["ver", "descargar"]),
   ("rc-oper", "recaudo", "Operación", _T),
     ("rc-prep", "rc-oper", "Preparación de informes", _T),
       ("rc-carga", "rc-prep", "Histórico", ["ver", "cargar", "publicar", "eliminar", "descargar"]),
       ("rc-iseg", "rc-prep", "Seguimiento mes", ["ver", "cargar", "editar", "publicar", "eliminar", "descargar"]),
       ("rc-ppto", "rc-prep", "Presupuesto", ["ver", "cargar", "editar", "publicar", "eliminar", "descargar"]),
       ("rc-excl", "rc-prep", "Exclusiones", ["ver", "cargar", "eliminar", "descargar"]),
   ("rc-ctl", "recaudo", "Control", _T),
     ("rc-par", "rc-ctl", "Parámetros", _T),
       ("rc-proy", "rc-par", "Proyectos", ["ver", "crear", "editar", "cargar", "descargar"]),
       ("rc-fran", "rc-par", "Franjas de mora", ["ver", "editar"]),
       ("rc-cump", "rc-par", "Cumplimiento", ["ver", "editar"]),
       ("rc-conc", "rc-par", "Tipos de conceptos", ["ver", "crear", "editar", "cargar", "descargar"]),
 ("desistimientos", None, "Desistimientos", _T),
   ("dd-dash", "desistimientos", "Depuración de desistidos", ["ver", "descargar"]),
     ("dd-oper", "dd-dash", "Operación", _T),
       ("dd-prep", "dd-oper", "Preparación de informes", _T),
         ("dd-base", "dd-prep", "Base de desistidos", ["ver", "cargar", "publicar", "eliminar", "descargar"]),
         ("dd-bal", "dd-prep", "Balances contables", ["ver", "cargar", "publicar", "eliminar", "descargar"]),
     ("dd-ctl", "dd-dash", "Control", _T),
       ("dd-bit", "dd-ctl", "Bitácora de seguimiento", ["ver", "crear", "eliminar"]),
       ("dd-par", "dd-ctl", "Parámetros", _T),
         ("dd-proy", "dd-par", "Proyectos", ["ver", "editar"]),
         ("dd-suc", "dd-par", "Sucursales", ["ver", "editar"]),
         ("dd-cta", "dd-par", "Inventario de cuentas", ["ver", "editar"]),
         ("dd-clas", "dd-par", "Clasificaciones", ["ver", "editar"]),
 ("recursos", None, "Gestión de Recursos · Traslados y Solicitudes", _T),
   ("r-audit", "recursos", "Auditoría de ingresos", _T),
   ("r-oper", "recursos", "Operación", _T),
     ("anticipos", "r-oper", "Fiduciaria", _T),
       ("a-alianza", "anticipos", "Alianza", _T), ("a-davi", "anticipos", "Davivienda", _T), ("a-aval", "anticipos", "Aval", _T),
     ("r-banc", "r-oper", "Bancaria", _CARGA),
       ("r-bbva", "r-banc", "BBVA", _CARGA),
   ("r-rep", "recursos", "Reportes", ["ver", "cargar", "editar", "eliminar", "descargar", "imprimir"]),
     ("r-ret", "r-rep", "Retiros a Tesorería", ["ver", "descargar"]), ("r-hbar", "r-rep", "Histórico de barridos", ["ver", "procesar", "descargar"]),
     ("capital", "r-rep", "Capital disponible por fecha", ["ver", "cargar", "editar", "eliminar", "descargar", "imprimir"]),
   ("r-ctl", "recursos", "Control", _T),
     ("r-fids", "r-ctl", "Fiduciarias", ["ver", "crear", "editar"]), ("r-par", "r-ctl", "Parámetros", ["ver", "editar"]),
     ("r-enc", "r-ctl", "Inventario de encargos", ["ver", "crear", "editar", "eliminar", "cargar", "descargar"]), ("r-bita", "r-ctl", "Bitácora", ["ver", "descargar"]),
 ("conciliaciones", None, "Bancos", _T),
   ("bx-cuentas", "conciliaciones", "Cuentas Bancarias", _T),
     ("b-inv", "bx-cuentas", "Inventario de Cuentas", ["ver", "crear", "editar", "descargar"]),
     ("bx-impext", "bx-cuentas", "Importar Extractos", _CARGA),
       ("b-extractos", "bx-impext", "Extractos BBVA", _CARGA),
     ("bx-diariog", "bx-cuentas", "Diario de Bancos por Extractos", ["ver", "publicar", "descargar"]),
       ("b-diario", "bx-diariog", "Extractos BBVA (diario)", ["ver", "publicar", "descargar"]),
   ("bx-conciliar", "conciliaciones", "Conciliar", _T),
     ("bx-importar", "bx-conciliar", "Importar Archivos", _CARGA),
       ("bx-auxg", "bx-importar", "Auxiliares Contables", _CARGA),
         ("b-aux", "bx-auxg", "Formato JDNet", _CARGA), ("b-auxpo", "bx-auxg", "Formato Portal One", _CARGA),
       ("b-ide", "bx-importar", "Identificación de recursos", _CARGA),
     ("b-eje", "bx-conciliar", "Nueva conciliación", ["ver", "procesar", "editar", "eliminar", "descargar"]),
     ("b-prep", "bx-conciliar", "Inspector", ["ver", "crear", "editar"]),
   ("bx-reportes", "conciliaciones", "Reportes", ["ver", "cargar", "imprimir", "descargar"]),
     ("b-cons", "bx-reportes", "Consultar Conciliaciones", ["ver", "imprimir", "descargar"]),
     ("b-ppen", "bx-reportes", "Partidas pendientes", ["ver", "cargar", "imprimir", "descargar"]),
     ("b-hist", "bx-reportes", "Ver Histórico por Clase", ["ver", "descargar"]),
   ("bx-control", "conciliaciones", "Control", _T),
     ("b-cierre", "bx-control", "Cierre de conciliaciones", ["ver", "editar"]),
     ("b-ctlpar", "bx-control", "Parámetros de conciliación", ["ver", "editar"]),
     ("b-pini", "bx-control", "Pendientes iniciales", ["ver", "cargar", "eliminar", "descargar"]),
     ("b-bita", "bx-control", "Bitácora", ["ver", "editar", "descargar"]),
   # 6.17.49 · Conciliaciones › Fondos de inversión (Alianza, Davivienda y Aval)
   ("fondosinv", "conciliaciones", "Fondos de inversión", _T),
     ("fi-conciliar", "fondosinv", "Conciliar", _T),
       ("fi-ext", "fi-conciliar", "Importar Extractos", _CARGA),
         ("fi-ext-ali", "fi-ext", "Alianza", _CARGA), ("fi-ext-davi", "fi-ext", "Davivienda", _CARGA), ("fi-ext-aval", "fi-ext", "Aval", _CARGA),
       ("fi-nueva", "fi-conciliar", "Nueva Conciliación (extracto vs libros)", ["ver", "procesar", "editar", "descargar"]),
         ("fi-con-ali", "fi-nueva", "Alianza", ["ver", "procesar", "editar", "descargar"]),
         ("fi-con-davi", "fi-nueva", "Davivienda", ["ver", "procesar", "editar", "descargar"]),
         ("fi-con-aval", "fi-nueva", "Aval", ["ver", "procesar", "editar", "descargar"]),
       ("fi-movn", "fi-conciliar", "Movimientos y notas", ["ver", "procesar", "editar", "descargar"]),
         ("fi-mov-ali", "fi-movn", "Alianza", ["ver", "procesar", "editar", "descargar"]),
         ("fi-mov-davi", "fi-movn", "Davivienda", ["ver", "procesar", "editar", "descargar"]),
         ("fi-mov-aval", "fi-movn", "Aval", ["ver", "procesar", "editar", "descargar"]),
       ("fi-pend", "fi-conciliar", "Pendientes", ["ver", "editar", "descargar"]),
     ("fi-rep", "fondosinv", "Reportes", ["ver", "imprimir", "descargar"]),
       ("fi-cons", "fi-rep", "Consultar conciliaciones", ["ver", "imprimir", "descargar"]),
     ("fi-ctl", "fondosinv", "Control", _T),
       ("fi-inv", "fi-ctl", "Inventario de Fondos", ["ver", "crear", "editar", "eliminar", "cargar", "descargar"]),
       ("fi-bita", "fi-ctl", "Parámetros", ["ver", "editar", "descargar"]),
       ("fi-concp", "fi-ctl", "Banco de conceptos", ["ver", "editar"]),
 ("contables", None, "Operación Contable", _T),
   ("oc-dep", "contables", "Depuraciones", _T), ("oc-desist", "contables", "Desistimientos", _T), ("oc-dian", "contables", "Ingresos vs DIAN", _T),
     ("di-dash", "oc-dian", "Ingresos vs DIAN · Dashboard", ["ver", "editar", "descargar"]),
       ("di-prep", "di-dash", "Operación", _T),
         ("di-imp", "di-prep", "Importar informes", _T),
           ("di-fdian", "di-imp", "Informe DIAN", ["ver", "cargar", "publicar", "eliminar"]), ("di-fprov", "di-imp", "Informe Proveedor", ["ver", "cargar", "publicar", "eliminar"]),
           ("di-ferp", "di-imp", "Informe de facturas ERP", ["ver", "cargar", "publicar", "eliminar"]), ("di-faux", "di-imp", "Auxiliar contable", ["ver", "cargar", "publicar", "eliminar"]),
         ("di-conc", "di-prep", "Conciliación", ["ver", "procesar", "editar", "descargar"]),
         ("di-gnf", "di-prep", "Gestión de No facturados", ["ver", "editar", "descargar"]),
       ("di-rep", "di-dash", "Reportes", _T),
         ("di-rfac", "di-rep", "Facturas por analizar", ["ver", "descargar"]), ("di-rsin", "di-rep", "Ingresos sin factura", ["ver", "descargar"]),
         ("di-rprov", "di-rep", "Proveedor vs DIAN", ["ver", "descargar"]), ("di-rres", "di-rep", "Resumen por compañía y mes", ["ver", "descargar"]), ("di-rbal", "di-rep", "Balance de prueba de ingresos", ["ver", "descargar"]), ("di-rcfe", "di-rep", "Conciliación contable vs facturación electrónica", ["ver", "descargar", "editar"]),
       ("di-ctl", "di-dash", "Control", _T),
         ("di-par", "di-ctl", "Parámetros", _T),
           ("di-usu", "di-par", "Base de usuarios", ["ver", "editar"]), ("di-cia", "di-par", "Base de compañías", ["ver", "editar"]),
           ("di-reg", "di-par", "Reglas del conciliador", ["ver", "editar"]),
           ("di-puc", "di-par", "PUC", ["ver", "editar"]), ("di-fis", "di-par", "Tratamiento fiscal", ["ver", "editar"]),
           ("di-con", "di-par", "Conceptos de gestión", ["ver", "editar"]),
         ("di-dm", "di-ctl", "Gestor de datos", ["ver", "cargar", "editar", "descargar"]),
   ("oc-anexos", "contables", "Anexos", ["ver", "descargar"]),
     ("ax-oper", "oc-anexos", "Operación", _T),
       ("ax-imp", "ax-oper", "Importar información", _T),
         ("ax-ibal", "ax-imp", "Balances", ["ver", "cargar"]), ("ax-icaj", "ax-imp", "Cajas", ["ver", "cargar"]),
         *[(f"ax-i{a}", "ax-imp", f"Informe Anexo {a}", ["ver", "cargar"]) for a in ("4", "5", "6", "7", "8", "9", "11")],
         ("ax-ides", "ax-imp", "Histórico de desistidos", ["ver", "cargar"]), ("ax-iesc", "ax-imp", "Consolidado de escrituración", ["ver", "cargar"]),
       ("ax-conc", "ax-oper", "Conciliación de anexos", ["ver", "procesar", "editar", "publicar", "descargar"]),
       ("ax-gpen", "ax-oper", "Alertas y pendientes", ["ver", "editar", "descargar"]),
     ("ax-rep", "oc-anexos", "Reportes", _T),
       ("ax-rpen", "ax-rep", "Partidas pendientes", ["ver", "descargar"]),
       ("ax-aud", "ax-rep", "Auditoría de anexos", ["ver", "editar", "descargar"]),
     ("ax-ctl", "oc-anexos", "Control", _T),
       ("ax-proy", "ax-ctl", "Proyectos y revisores fiscales", ["ver", "editar", "cargar"]),
       ("ax-cta", "ax-ctl", "Matriz de cuentas y tolerancias", ["ver", "editar"]),
       ("ax-mod", "ax-ctl", "Modelos y firmas", ["ver", "editar"]),
       ("ax-par", "ax-ctl", "Parámetros", _T),
         ("ax-tpen", "ax-par", "Tratamiento de pendientes", ["ver", "editar"]),
         ("ax-a8x", "ax-par", "AN8 excluidos", ["ver", "editar"]),
         ("ax-rva", "ax-par", "Revisores de anexos", ["ver", "editar"]),
       ("ax-bita", "ax-ctl", "Bitácora", ["ver"]),
   ("oc-cierre", "contables", "Cierre", _T),
     ("sg-dash", "oc-cierre", "Sobregiros en cartera", ["ver", "editar", "descargar"]),
       ("sg-oper", "sg-dash", "Operación", _T),
         ("sg-prep", "sg-oper", "Preparar informes", _T),
           ("sg-bal", "sg-prep", "Importar balances", ["ver", "cargar", "publicar", "eliminar", "descargar"]),
       ("sg-ctl", "sg-dash", "Control", _T),
         ("sg-bit", "sg-ctl", "Bitácora de gestión", ["ver", "descargar"]),
         ("sg-par", "sg-ctl", "Parámetros", _T),
           ("sg-cia", "sg-par", "Compañías", ["ver", "editar"]),
           ("sg-cta", "sg-par", "Cuentas a revisar", ["ver", "editar"]),
   ("imp", "contables", "Certificados y retenciones", _T), ("liq", "contables", "Patrimonios en Liquidación", _T), ("liqpv", "contables", "Preventas en Liquidación", _T),
   ("c-antic", "contables", "Solicitudes y Registro de Anticipos", _T), ("saldos", "contables", "Saldos en Fiducia", _T),
   ("fondos", "contables", "Conciliación de Fondos y Encargos", _T),
 ("reportes", None, "Informes contables", _T),
   ("vinculaciones", "reportes", "Vinculaciones", _T),
   ("r-anexos", "reportes", "Anexos", _T), ("r-saldos", "reportes", "Saldos Contables", _T), ("r-liq", "reportes", "Liquidación de Patrimonios", _T),
   ("preventas", "reportes", "Liquidación de Preventas", _T), ("r-flujo", "reportes", "Flujos de Caja Fiduciarios", _T),
   ("r-fid", "reportes", "Saldos contables en fiducia", ["ver", "descargar"]),
     ("sf-oper", "r-fid", "Operación", _T),
       ("sf-prep", "sf-oper", "Preparación de informes", _T),
         ("sf-proy", "sf-prep", "Base de proyectos", ["ver", "crear", "editar", "cargar", "descargar"]),
       ("sf-sal", "sf-oper", "Importar saldos Portal One", ["ver", "cargar", "editar", "publicar", "eliminar", "descargar"]),
       ("sf-cpc", "sf-oper", "Importar informe CPC", ["ver", "cargar", "publicar", "eliminar"]),
     ("sf-inf", "r-fid", "Informe de saldos por proyecto", ["ver", "descargar"]),
     ("sf-sin", "r-fid", "Saldos sin cruzar", ["ver", "editar", "descargar"]),
     ("sf-ctl", "r-fid", "Control", _T),
       ("sf-par", "sf-ctl", "Parámetros", _T),
         ("sf-tipos", "sf-par", "Tipos de proyecto", ["ver", "editar"]), ("sf-est", "sf-par", "Estados", ["ver", "editar"]),
         ("sf-dic", "sf-par", "Diccionario de torres", ["ver", "editar"]),
       ("sf-bita", "sf-ctl", "Bitácora", ["ver", "descargar"]),
   ("co-dash", "reportes", "Capitales ociosos en fiducia", ["ver", "descargar"]),
     ("co-oper", "co-dash", "Operación", _T),
       ("co-prep", "co-oper", "Preparación de informes", _T),
         ("co-hist", "co-prep", "Histórico de recaudo", ["ver", "cargar", "publicar", "eliminar", "descargar"]),
     ("co-ctl", "co-dash", "Control", _T),
       ("co-par", "co-ctl", "Parámetros", _T),
         ("co-kr", "co-par", "KR y objetivo", ["ver", "editar"]),
         ("co-notas", "co-par", "Notas", ["ver", "crear", "eliminar"]),
 ("herramientas", None, "Herramientas", _T),
   ("h-fid", "herramientas", "Fiduciarias", _T),
     ("f-alianza", "h-fid", "Alianza Fiduciaria", _T),
       ("fa-des", "f-alianza", "Descargar extractos", _T), ("fa-ext", "f-alianza", "Extraer y consolidar extractos", _T), ("fa-not", "f-alianza", "Crear notas contables", _T),
     ("f-aval", "h-fid", "Aval Fiduciaria", _T),
     ("f-davi", "h-fid", "Fiduciaria Davivienda", _T), ("fd-ext", "f-davi", "Extraer extractos", _T),
   ("h-bancos", "herramientas", "Bancos", _T),
     ("bbva", "h-bancos", "BBVA", _T),
       ("bb-ren", "bbva", "Renombrar extractos", _T), ("bb-conv", "bbva", "Convertir y consolidar extractos", _T), ("bb-ocr", "bbva", "OCR de extractos", _T),
   ("h-otras", "herramientas", "Otras", _T),
 ("configuracion", None, "Configuración", _T),
   ("params", "configuracion", "Parámetros", _T),
     ("p-cart", "params", "Inventario Contable de Cartera", _T),
     ("p-enc", "params", "Inventario de Encargos", _T), ("p-res", "params", "Alianza · reglas y carta", _T), ("p-davi", "params", "Davivienda · reglas y carta", _T),
     ("p-invb", "params", "Inventario Bancos", _T), ("p-suc", "params", "Sucursales", _T),
 # ---- fuera de las áreas (6.18.0)
 ("admin", None, "Administración del WorkSpace", ["ver", "crear", "editar", "eliminar", "cargar", "descargar"]),
   ("usuarios", "admin", "Usuarios", ["ver", "crear", "editar", "eliminar"]),
   ("p-cargo", "admin", "Cargos y perfiles", ["ver", "crear", "editar", "eliminar"]),
   ("copias", "admin", "Copias de Seguridad", ["ver", "crear", "editar", "eliminar", "cargar", "descargar"]),
 ("sop", None, "Soporte del WorkSpace", ["ver", "editar", "descargar"]),
   ("soporte", "sop", "Bandeja de casos", ["ver", "editar", "descargar"]),
   ("soporte-man", "sop", "Manual Código", ["ver", "editar", "descargar"]),
     ("manual", "soporte-man", "Manual Usuario (biblioteca)", ["ver", "descargar"]),
   ("soporte-comp", "sop", "Banco de componentes", ["ver"]),
   ("soporte-consola", "sop", "Consola de datos", ["ver"]),
]
# Versión de prueba: solo Operación Contable › Ingresos vs DIAN
_P0 = {x[0]: x[1] for x in ARBOL}
def _raiz(n):
    while _P0.get(n): n = _P0[n]
    return n
def _bajo_dian(n):
    while n:
        if n == "oc-dian": return True
        n = _P0.get(n)
    return False
ARBOL = [x for x in ARBOL if x[0] in ("contables", "admin", "usuarios") or _bajo_dian(x[0])]
PADRE = {n: p for n, p, _, _ in ARBOL}
ACC_NODO = {n: a for n, _, _, a in ARBOL}
HIJOS = {}
for _n, _p, _, _ in ARBOL:
    if _p: HIJOS.setdefault(_p, []).append(_n)

def _bajo(n):
    """El nodo y todos sus descendientes."""
    out = [n]
    for h in HIJOS.get(n, []): out += _bajo(h)
    return out

def resuelve(perm, nodo, accion):
    """¿Esos permisos dan «accion» en «nodo»? Busca el nodo con permisos propios más cercano hacia arriba.
    Un MÓDULO (raíz) se permite si él o cualquiera de sus submódulos lo permite (para ver el menú y las rutas generales)."""
    if nodo in PADRE and PADRE[nodo] is None:
        return any(_propio(perm, x, accion) for x in _bajo(nodo))
    return _propio(perm, nodo, accion)

_SIN_HERENCIA = {"di-dm"}

def _propio(perm, nodo, accion):
    if nodo in _SIN_HERENCIA:
        return accion in perm.get(nodo, [])
    x = nodo
    while x:
        if x in perm: return accion in perm[x]
        x = PADRE.get(x)
    return False

def arbol(): return [{"id": n, "padre": p, "nombre": t, "acciones": a} for n, p, t, a in ARBOL]

_ADMIN_DEFAULT = {"admin": {"nombre": "Administrador MARVAL", "hash": generate_password_hash("Marval2026*"),
                                "rol": "admin", "activo": True, "permisos": {}, "area": "cartera", "v_areas": 1}}

def _leer():
    if not os.path.exists(ARCHIVO):
        try:
            os.makedirs(os.path.dirname(ARCHIVO), exist_ok=True)
            _guardar(json.loads(json.dumps(_ADMIN_DEFAULT)))
        except OSError:
            return json.loads(json.dumps(_ADMIN_DEFAULT))
    with open(ARCHIVO, encoding="utf-8") as f:
        d = json.load(f)
    if any(not v.get("v_areas") for v in d.values()):
        _migrar_areas(d)
        try: _guardar(d)
        except OSError: pass
    return d

# 6.18.0 · Usuarios, Cargos, Copias y Soporte salieron de Configuración (Cartera) a Administración / Soporte del WorkSpace.
# Para que nadie gane ni pierda acceso, a cada usuario se le escribe en esos nodos lo que antes heredaba de Configuración.
_PADRE_ANTES = {"usuarios": "configuracion", "copias": "configuracion", "soporte": "configuracion", "soporte-man": "configuracion",
                "p-cargo": "params", "params": "configuracion", "configuracion": None}

def _migrar_areas(d):
    for v in d.values():
        if v.get("v_areas"): continue
        p = v.setdefault("permisos", {})
        for n in ("usuarios", "p-cargo", "copias", "soporte", "soporte-man"):
            if n in p: continue
            x = _PADRE_ANTES[n]
            while x and x not in p: x = _PADRE_ANTES.get(x)
            if x: p[n] = [a for a in p[x] if a in ACC_NODO[n]]
        v.setdefault("area", AREAS[0]["id"]); v["v_areas"] = 1

def areas_de(u):
    """Áreas a las que entra el usuario: las que tienen al menos un módulo con «ver» (el administrador, todas)."""
    return [a["id"] for a in AREAS if u.get("rol") == "admin" or any(resuelve(u.get("permisos", {}), m, "ver") for m in a["modulos"])]

def area_principal(u):
    ids = [a["id"] for a in AREAS]
    return u.get("area") if u.get("area") in ids else ids[0]

def _guardar(d):
    with open(ARCHIVO, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False, indent=2)

def verificar(usuario, clave):
    u = _leer().get(usuario)
    return u if u and u["activo"] and check_password_hash(u["hash"], clave) else None

def _es_catalyst():
    from core import catalyst_client as _ds
    return _ds.is_catalyst_backend()


def usuario_actual():
    """Devuelve el diccionario del usuario autenticado (g.ws_user en Catalyst o usuarios.json en local)."""
    if has_request_context():
        u = getattr(g, "ws_user", None)
        if u is not None:
            return u
    uid = session.get("usuario")
    if not uid:
        return None
    if _es_catalyst():
        from core import catalyst_client as _ds
        return _ds.ws_usuario_obtener(uid)
    return _leer().get(uid)


def permitido(modulo, accion="ver"):
    """Función central de permisos: admin todo; el resto según su árbol (módulo > submódulo > …), con herencia.
    modulo puede ser un nodo o una tupla de nodos (basta con uno)."""
    u = usuario_actual()
    if not u or not u.get("activo"):
        return False
    if u.get("rol") == "admin": return True
    return any(resuelve(u.get("permisos") or {}, m, accion) for m in (modulo if isinstance(modulo, (tuple, list)) else (modulo,)))


def requiere(modulo, accion="ver"):
    def deco(f):
        @wraps(f)
        def w(*a, **k):
            if has_request_context():
                err = getattr(g, "_ws_auth_error", None)
                if err:
                    code, msg = err
                    return jsonify(error=msg), code
            if "usuario" not in session:
                return jsonify(error="Sesión no iniciada"), 401
            u = usuario_actual()
            if not u or not u.get("activo"):
                return jsonify(error="Usuario inactivo o no autorizado"), 403
            if modulo != "sesion" and not permitido(modulo, accion):
                return jsonify(error="Sin permiso"), 403
            return f(*a, **k)
        return w
    return deco

# ---- Cargos (Parámetros > Cargos): nivel, nombre, vista de Inicio y perfil de permisos sugerido
CARGOS_F = _rutas.ruta("sistema", "cargos.json")
PERFILES_F = _rutas.ruta("sistema", "perfiles_cargo.json")       # versión anterior (solo perfiles); se migra
VISTAS = {"dir": "Dirección", "ana": "Análisis", "ope": "Operación"}   # un cargo puede tener varias: en Inicio cambia entre ellas
NIVELES = ["Director", "Coordinador", "Analista", "Profesional", "Asesor"]        # jerarquía de la empresa (de mayor a menor)
VISTA_NIVEL = {"Director": "dir", "Coordinador": "dir", "Analista": "ana", "Profesional": "ana", "Asesor": "ope"}
def _orden(c): return (NIVELES.index(c["nivel"]) if c["nivel"] in NIVELES else 99, c["nombre"].lower())
_OPER = ["recaudo", "recursos", "conciliaciones", "contables", "reportes", "herramientas"]
def _todo(mods, acc): return {m: list(acc) for m in mods}
CARGOS_BASE = [
    {"nivel": "Director", "nombre": "Director", "permisos": {**_todo(_OPER, ["ver", "procesar", "exportar", "imprimir", "descargar"]), "configuracion": ["ver"]}},
    {"nivel": "Coordinador", "nombre": "Coordinador", "permisos": {**_todo(_OPER, ["ver", "crear", "editar", "procesar", "exportar", "imprimir", "cargar", "descargar"]), "configuracion": ["ver"]}},
    {"nivel": "Analista", "nombre": "Analista", "permisos": _todo(_OPER, ["ver", "crear", "editar", "exportar", "imprimir", "cargar", "descargar"])},
    {"nivel": "Profesional", "nombre": "Profesional", "permisos": _todo(_OPER, ["ver", "crear", "editar", "exportar", "imprimir", "cargar", "descargar"])},
    {"nivel": "Asesor", "nombre": "Asesor", "permisos": _todo(["recaudo", "recursos", "reportes", "herramientas"], ["ver", "crear", "exportar", "imprimir", "descargar"])},
]

def _guardar_cargos(L):
    L = sorted(L, key=_orden)
    with open(CARGOS_F, "w", encoding="utf-8") as f: json.dump(L, f, ensure_ascii=False, indent=2)

def cargos():
    """Lista de cargos ordenada por nivel. La primera vez se crea con los 5 cargos base (y los perfiles ya guardados)."""
    try:
        with open(CARGOS_F, encoding="utf-8") as f: L = json.load(f)
    except (OSError, ValueError):
        L = json.loads(json.dumps(CARGOS_BASE))
        try:
            with open(PERFILES_F, encoding="utf-8") as f: viejo = json.load(f)
            for c in L: c["permisos"] = viejo.get(c["nombre"], c["permisos"])
        except (OSError, ValueError): pass
        try:
            os.makedirs(os.path.dirname(CARGOS_F), exist_ok=True); _guardar_cargos(L)
        except OSError:
            pass
    for c in L:
        if not isinstance(c.get("nivel"), str):                       # versión anterior: nivel numérico 1..5
            try: c["nivel"] = NIVELES[min(max(int(c["nivel"]), 1), len(NIVELES)) - 1]
            except (TypeError, ValueError): c["nivel"] = NIVELES[-1]
        vs = c.get("vistas")
        if not isinstance(vs, list):                                  # versión anterior: una sola «vista»
            v = c.pop("vista", None)
            vs = list(VISTAS) if v == "todas" else [v]
        c.pop("vista", None)
        c["vistas"] = [v for v in VISTAS if v in vs] or [VISTA_NIVEL.get(c["nivel"], "ope")]   # por defecto, según el nivel
        c["permisos"] = limpiar(c.get("permisos"))
    return sorted(L, key=_orden)

def nombres_cargos(): return [c["nombre"] for c in cargos()]

def cargos_simple(): return [{"nombre": c["nombre"], "nivel": c["nivel"]} for c in cargos()]

def perfiles_nivel(): return {c["nivel"]: limpiar(c["permisos"]) for c in CARGOS_BASE}

def cargos_det():
    us = _leer().values()
    return [{**c, "usuarios": sum(1 for u in us if u.get("cargo") == c["nombre"])} for c in cargos()]

def perfiles(): return {c["nombre"]: c["permisos"] for c in cargos()}

def vistas_de(cargo):
    return next((c["vistas"] for c in cargos() if c["nombre"] == cargo), [])

def guardar_cargo(d, original=None, aplicar=False):
    """Crea o edita un cargo. Si cambia el nombre, los usuarios que lo tenían quedan con el nombre nuevo.
    aplicar=True copia el perfil de permisos a los usuarios (no administradores) con ese cargo. Devuelve cuántos se actualizaron."""
    nombre = " ".join(str(d.get("nombre", "")).split())
    if not nombre: raise ValueError("Escriba el nombre del cargo")
    nivel = d.get("nivel")
    if nivel not in NIVELES: raise ValueError("Elija el nivel del cargo")
    vistas = [v for v in VISTAS if v in (d.get("vistas") or [])]
    if not vistas: raise ValueError("Marque al menos una vista de Inicio")
    with _lock:
        L = cargos()
        if any(c["nombre"].lower() == nombre.lower() and c["nombre"] != original for c in L): raise ValueError(f"Ya existe el cargo «{nombre}»")
        nuevo = {"nivel": nivel, "nombre": nombre, "vistas": vistas, "permisos": limpiar(d.get("permisos"))}
        if original:
            if not any(c["nombre"] == original for c in L): raise KeyError
            L = [nuevo if c["nombre"] == original else c for c in L]
        else: L.append(nuevo)
        _guardar_cargos(L)
        us, n, cambio = _leer(), 0, False
        for u in us.values():
            if original and original != nombre and u.get("cargo") == original: u["cargo"] = nombre; cambio = True
            if aplicar and u.get("cargo") == nombre and u.get("rol") != "admin": u["permisos"] = nuevo["permisos"]; n += 1; cambio = True
        if cambio: _guardar(us)
    return n

def eliminar_cargo(nombre):
    with _lock:
        L = cargos()
        if not any(c["nombre"] == nombre for c in L): raise KeyError
        n = sum(1 for u in _leer().values() if u.get("cargo") == nombre)
        if n: raise ValueError(f"No se puede eliminar: {n} usuario{'s tienen' if n > 1 else ' tiene'} el cargo «{nombre}». Cámbieles el cargo primero.")
        _guardar_cargos([c for c in L if c["nombre"] != nombre])

# Módulos cuyos trámites un usuario puede «seguir» en Inicio (además de los suyos y los que le llegan para aprobar)
SEGUIBLES = {}

def seguir_de(usuario):
    return [m for m in (_leer().get(usuario) or {}).get("seguir", []) if m in SEGUIBLES]

def listar():
    return {k: {**{x: v[x] for x in ("nombre", "rol", "activo", "permisos")}, "cargo": v.get("cargo", ""), "seguir": [m for m in v.get("seguir", []) if m in SEGUIBLES],
                "area": area_principal(v), "areas": areas_de(v)} for k, v in _leer().items()}

def con_permiso(nodo, accion="ver"):
    """Usuarios activos que tienen esa acción en ese nodo (los administradores siempre)."""
    return [k for k, v in _leer().items() if v["activo"] and (v["rol"] == "admin" or resuelve(v["permisos"], nodo, accion))]

def guardar_usuario(usuario, nombre, rol, permisos, activo=True, clave=None, cargo="", seguir=None, area=None):
    with _lock:
        d = _leer(); u = d.get(usuario, {})
        u.update(nombre=nombre, rol=rol if rol in ("admin", "usuario") else "usuario", activo=activo,
                 permisos=limpiar(permisos), seguir=[m for m in (seguir or []) if m in SEGUIBLES])
        u["cargo"] = cargo if cargo in nombres_cargos() + [""] else u.get("cargo", "")
        u["area"] = area if area in [a["id"] for a in AREAS] else area_principal(u); u["v_areas"] = 1
        if clave: u["hash"] = generate_password_hash(clave)
        if "hash" not in u: raise ValueError("Falta la contraseña")
        d[usuario] = u; _guardar(d)

def limpiar(p):
    """Solo nodos del árbol y, en cada uno, sus acciones (en el orden de ACCIONES)."""
    return {m: [a for a in ACCIONES if a in acc and a in ACC_NODO[m]] for m, acc in (p or {}).items() if m in ACC_NODO and isinstance(acc, list)}

def cambiar(usuario, **campos):
    with _lock:
        d = _leer(); u = d[usuario]
        if "clave" in campos: u["hash"] = generate_password_hash(campos.pop("clave"))
        if "permisos" in campos: campos["permisos"] = limpiar(campos["permisos"])
        if campos.get("rol") not in (None, "admin", "usuario"): campos.pop("rol")
        if "cargo" in campos and campos["cargo"] not in nombres_cargos() + [""]: campos.pop("cargo")
        if "seguir" in campos: campos["seguir"] = [m for m in (campos["seguir"] or []) if m in SEGUIBLES]
        if "area" in campos and campos["area"] not in [a["id"] for a in AREAS]: campos.pop("area")
        u.update(campos); _guardar(d)

def admins_activos(excepto=None):
    return [k for k, v in _leer().items() if v["rol"] == "admin" and v["activo"] and k != excepto]


_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def extraer_identidad(correo: str):
    """Normaliza correo en minúsculas y extrae su prefijo corporativo (antes de @)."""
    c = (correo or "").strip().lower()
    prefijo = c.split("@", 1)[0] if "@" in c else c
    return c, prefijo


def resolver_usuario_catalyst(cu: dict, registrar_ingreso: bool = False, headers_snapshot=None):
    """Valida y resuelve el perfil WorkSpace (ws_usuarios) para un usuario autenticado por Catalyst."""
    from core import catalyst_client as _ds

    if not cu or not cu.get("email_id"):
        return None, "sin_sesion", "Sesión no iniciada"
    if str(cu.get("status") or "ACTIVE").upper() == "DISABLED":
        return None, "inactivo", "Su cuenta está deshabilitada en Catalyst."

    correo, prefijo = extraer_identidad(cu.get("email_id"))
    nombre_cat = " ".join(p for p in [cu.get("first_name"), cu.get("last_name")] if p).strip() or correo
    cat_uid = str(cu.get("user_id") or "")
    role_name = str(((cu.get("role_details") or {}).get("role_name")) or "").strip().lower()
    es_cat_admin = role_name == "app administrator"

    u = _ds.ws_usuario_obtener(correo, headers_snapshot=headers_snapshot)
    if u is None:
        if es_cat_admin:
            u = _ds.ws_usuario_guardar({
                "email": correo,
                "prefijo": prefijo,
                "nombre": nombre_cat,
                "rol": "admin",
                "area": AREAS[0]["id"],
                "activo": True,
                "permisos": {},
                "catalyst_user_id": cat_uid,
                "ultimo_ingreso": "",
            }, actor_email=correo, headers_snapshot=headers_snapshot)
        else:
            return None, "no_autorizado", f"El correo {correo} no está habilitado en WorkSpace. Solicite acceso a un administrador."

    if not u.get("activo", True):
        return None, "inactivo", f"El usuario {correo} se encuentra inactivo en WorkSpace."

    u["correo"] = correo
    u["prefijo"] = u.get("prefijo") or prefijo
    u["permisos"] = limpiar(u.get("permisos"))
    if registrar_ingreso:
        _ds.ws_usuario_registrar_ingreso(correo, u["prefijo"], cat_uid, nombre=nombre_cat, headers_snapshot=headers_snapshot)
    return u, "ok", ""


def listar_catalyst(headers_snapshot=None):
    """Lista usuarios de ws_usuarios en formato compatible con el panel Administración › Usuarios."""
    from core import catalyst_client as _ds
    out = {}
    for email, v in _ds.ws_usuarios_listar(headers_snapshot=headers_snapshot).items():
        perm = limpiar(v.get("permisos"))
        u_norm = {**v, "permisos": perm}
        out[email] = {
            "nombre": v.get("nombre") or email,
            "correo": email,
            "prefijo": v.get("prefijo") or extraer_identidad(email)[1],
            "rol": v.get("rol") or "usuario",
            "activo": bool(v.get("activo", True)),
            "permisos": perm,
            "cargo": v.get("cargo") or "",
            "seguir": [],
            "area": area_principal(u_norm),
            "areas": areas_de(u_norm),
            "ultimo_ingreso": v.get("ultimo_ingreso") or "",
        }
    return out


def admins_activos_catalyst(excepto=None, headers_snapshot=None):
    from core import catalyst_client as _ds
    ex = (excepto or "").strip().lower()
    return [
        k for k, v in _ds.ws_usuarios_listar(headers_snapshot=headers_snapshot).items()
        if v.get("rol") == "admin" and v.get("activo", True) and k != ex
    ]


def guardar_usuario_catalyst(email, nombre, rol, permisos, activo=True, cargo="", area=None, actor_email="", headers_snapshot=None):
    from core import catalyst_client as _ds
    correo, prefijo = extraer_identidad(email)
    if not _EMAIL_RE.match(correo):
        raise ValueError("Ingrese un correo electrónico válido")
    nombre = " ".join(str(nombre or "").split())
    if not nombre:
        raise ValueError("Ingrese el nombre completo")
    rol_norm = "admin" if rol == "admin" else "usuario"
    existente = _ds.ws_usuario_obtener(correo, headers_snapshot=headers_snapshot)
    if existente and existente.get("rol") == "admin" and existente.get("activo") and (rol_norm != "admin" or not activo):
        if not admins_activos_catalyst(excepto=correo, headers_snapshot=headers_snapshot):
            raise ValueError("Debe quedar al menos un administrador activo")
    area_ok = area if area in [a["id"] for a in AREAS] else AREAS[0]["id"]
    return _ds.ws_usuario_guardar({
        "email": correo,
        "prefijo": prefijo,
        "nombre": nombre,
        "rol": rol_norm,
        "cargo": cargo if cargo in nombres_cargos() + [""] else (existente.get("cargo", "") if existente else ""),
        "area": area_ok,
        "activo": bool(activo),
        "permisos": limpiar(permisos),
        "catalyst_user_id": existente.get("catalyst_user_id", "") if existente else "",
        "ultimo_ingreso": existente.get("ultimo_ingreso", "") if existente else "",
    }, actor_email=actor_email, headers_snapshot=headers_snapshot)


def cambiar_catalyst(email, actor_email="", headers_snapshot=None, **campos):
    from core import catalyst_client as _ds
    correo, _ = extraer_identidad(email)
    actual = _ds.ws_usuario_obtener(correo, headers_snapshot=headers_snapshot)
    if not actual:
        raise KeyError(correo)
    nuevo_rol = campos.get("rol", actual.get("rol", "usuario"))
    if nuevo_rol not in ("admin", "usuario"):
        nuevo_rol = actual.get("rol", "usuario")
    nuevo_activo = bool(campos.get("activo", actual.get("activo", True)))
    if actual.get("rol") == "admin" and actual.get("activo") and (nuevo_rol != "admin" or not nuevo_activo):
        if not admins_activos_catalyst(excepto=correo, headers_snapshot=headers_snapshot):
            raise ValueError("Debe quedar al menos un administrador activo")
    return guardar_usuario_catalyst(
        correo,
        campos.get("nombre", actual.get("nombre")),
        nuevo_rol,
        campos.get("permisos", actual.get("permisos")),
        activo=nuevo_activo,
        cargo=campos.get("cargo", actual.get("cargo", "")),
        area=campos.get("area", actual.get("area")),
        actor_email=actor_email,
        headers_snapshot=headers_snapshot,
    )
