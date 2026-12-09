"""Catálogos y tablas ligeras de DIAN en Catalyst Data Store (con caché L1 invalidada por ds_version)."""
import io
import re
import threading
from collections import defaultdict
from typing import Any, Dict, Iterable, List, Optional, Tuple

from core import catalyst_client as cc
from core import locks_jobs as lj
from modulos.dian import dominio as dom
from modulos.dian.schema import LH, SMALL_VIEW_SCHEMAS, res_mov_bucket

_INIT_LOCK = threading.Lock()
_INIT_DONE = False

_CAT_LOCK = threading.Lock()
_CAT_CACHE: Dict[str, Tuple[str, Any]] = {}


def invalidar_catalogos() -> None:
    with _CAT_LOCK:
        _CAT_CACHE.clear()


def reset_seeded() -> None:
    global _INIT_DONE
    with _INIT_LOCK:
        _INIT_DONE = False


def _ds_cached(table_name: str, order_by: str = "") -> List[Dict[str, Any]]:
    ver = LH.get_ds_version()
    key = f"{table_name}:{order_by}"
    with _CAT_LOCK:
        hit = _CAT_CACHE.get(key)
        if hit is not None and hit[0] == ver:
            return list(hit[1])
    rows = cc.zcql_fetch_all(table_name, "*", order_by=order_by)
    with _CAT_LOCK:
        _CAT_CACHE[key] = (ver, rows)
    return list(rows)


def _bump_ds() -> None:
    LH.bump_ds_version()
    invalidar_catalogos()


def iniciar() -> None:
    global _INIT_DONE
    if _INIT_DONE:
        return
    with _INIT_LOCK:
        if _INIT_DONE:
            return
        try:
            reg = cc.zcql_fetch_all("di_reglas", "clave, valor")
            exist = {str(r.get("clave") or ""): str(r.get("valor") or "") for r in reg}
            to_ins = []
            for k, v in dom.REGLAS_INI.items():
                if k not in exist:
                    to_ins.append({"clave": k, "valor": str(v)})
            if "fiscal_sembrado" not in exist:
                fis_ex = cc.zcql_fetch_all("di_fiscal", "key_fiscal")
                if not fis_ex:
                    cc.insert_rows(
                        "di_fiscal",
                        [
                            {
                                "key_fiscal": f"{p_}|",
                                "prefijo": p_,
                                "compania": "",
                                "descripcion": d_,
                                "pct_ajuste": float(a_),
                                "no_facturable": n_,
                                "depurar": 1,
                                "actualizado_por": "sistema",
                                "actualizado_en": dom.ahora(),
                            }
                            for p_, d_, a_, n_ in dom.FISCAL_SUGERIDO
                        ],
                    )
                to_ins.append({"clave": "fiscal_sembrado", "valor": "1"})
            if to_ins:
                cc.insert_rows("di_reglas", to_ins)
                _bump_ds()
            _INIT_DONE = True
        except Exception:
            pass


def _sync_catalog(table_name: str, key_col: str, new_rows: List[Dict[str, Any]]) -> None:
    existing = cc.zcql_fetch_all(table_name, "*")
    ex_map = {str(r.get(key_col) or ""): r for r in existing}
    new_map = {str(r.get(key_col) or ""): r for r in new_rows}
    to_del = [r["ROWID"] for k, r in ex_map.items() if k not in new_map and r.get("ROWID")]
    to_ins, to_upd = [], []
    for k, r in new_map.items():
        if k in ex_map:
            to_upd.append({"ROWID": str(ex_map[k]["ROWID"]), **r})
        else:
            to_ins.append(r)
    if to_del:
        cc.delete_by_rowids(table_name, to_del)
    if to_upd:
        cc.update_rows(table_name, to_upd)
    if to_ins:
        cc.insert_rows(table_name, to_ins)
    _bump_ds()


# ------------------------------------------------------------------ Reglas
def reglas() -> Dict[str, Any]:
    iniciar()
    R = {str(r.get("clave") or ""): str(r.get("valor") or "") for r in _ds_cached("di_reglas")}
    return {
        "tolerancia": float(R.get("tolerancia") or 1),
        "cuentas": R.get("cuentas") or "4 8???4",
        "campo_usuario": R.get("campo_usuario") or "USUARIO_CREACION",
        "causales": [x.strip() for x in (R.get("causales") or dom.REGLAS_INI["causales"]).split("\n") if x.strip()],
    }


def guardar_reglas(d: Dict[str, Any], usuario: str) -> Dict[str, Any]:
    iniciar()
    t = dom.num(d.get("tolerancia"))
    if t < 0 or t > 100000:
        raise ValueError("La tolerancia debe estar entre 0 y 100.000 pesos")
    cu = " ".join(re.sub(r"[^0-9?]", "", x) for x in re.split(r"[\s,;]+", str(d.get("cuentas") or "")) if re.sub(r"[^0-9?]", "", x).strip("?"))
    if not cu:
        raise ValueError("Indique al menos un patrón de cuenta de ingreso (ej. 4 y 8???4)")
    cp = str(d.get("campo_usuario") or "USUARIO_CREACION").upper()
    if cp not in ("USUARIO_CREACION", "USUARIO_TRANSACCION"):
        raise ValueError("Campo de usuario no válido")
    ca_in = d.get("causales") if isinstance(d.get("causales"), list) else str(d.get("causales") or "").split("\n")
    ca = "\n".join(x.strip()[:80] for x in ca_in if x.strip())
    if not ca:
        raise ValueError("Indique al menos una causal de pendientes")
    existing = {str(r.get("clave") or ""): str(r.get("ROWID") or "") for r in cc.zcql_fetch_all("di_reglas", "ROWID, clave")}
    for k, v in (("tolerancia", str(t)), ("cuentas", cu), ("campo_usuario", cp), ("causales", ca)):
        if k in existing and existing[k]:
            cc.update_row("di_reglas", {"ROWID": existing[k], "clave": k, "valor": v})
        else:
            cc.insert_row("di_reglas", {"clave": k, "valor": v})
    _bump_ds()
    return {"ok": True, "reglas": reglas()}


# ------------------------------------------------------------------ PUC
def puc() -> Dict[str, Any]:
    iniciar()
    rows = [
        {"codigo": str(r.get("codigo") or ""), "nombre": str(r.get("nombre") or ""), "nivel": str(r.get("nivel") or "")}
        for r in _ds_cached("di_puc")
    ]
    rows.sort(key=lambda x: x["codigo"])
    return {"puc": rows}


def guardar_puc(filas: List[Dict[str, Any]], usuario: str) -> Dict[str, Any]:
    iniciar()
    L, vistos = [], set()
    for f in filas or []:
        k = dom.dig(f.get("codigo"))
        if not k:
            continue
        if k in vistos:
            raise ValueError(f"La cuenta {k} está repetida")
        vistos.add(k)
        L.append({
            "codigo": k,
            "nombre": dom._txt(f.get("nombre")).upper(),
            "nivel": dom.nivel_txt(f.get("nivel"), f.get("codigo")),
            "actualizado_por": usuario,
            "actualizado_en": dom.ahora(),
        })
    _sync_catalog("di_puc", "codigo", L)
    return {"ok": True, "n": len(L)}


def mapa_puc() -> Dict[str, str]:
    return {str(r.get("codigo") or ""): str(r.get("nombre") or "") for r in _ds_cached("di_puc") if r.get("codigo")}


def niveles_puc() -> Dict[str, str]:
    return {
        str(r.get("codigo") or ""): (str(r.get("nivel") or "") or dom.nivel_puc(r.get("codigo")))
        for r in _ds_cached("di_puc")
        if r.get("codigo")
    }


# ------------------------------------------------------------------ Usuarios & Áreas
class Areas(dict):
    def __init__(self):
        super().__init__(
            (dom.ukey(r.get("usuario")), str(r.get("area") or "").strip().upper())
            for r in _ds_cached("di_usuarios")
            if r.get("usuario")
        )

    def __getitem__(self, u):
        return self.get(dom.ukey(u), "")

    def quien(self, *us):
        vals = [u for u in us if u]
        return next((u for u in vals if self[u]), vals[0] if vals else "")


def usuarios() -> Dict[str, Any]:
    iniciar()
    rows = [
        {"usuario": str(r.get("usuario") or ""), "nombre": str(r.get("nombre") or ""), "area": str(r.get("area") or "")}
        for r in _ds_cached("di_usuarios")
    ]
    rows.sort(key=lambda x: (x["area"], x["usuario"]))
    return {"usuarios": rows}


def usuarios_area() -> List[Dict[str, Any]]:
    return [u for u in usuarios()["usuarios"] if u["area"]]


def refrescar_areas(comps_objetivo: Optional[Iterable[str]] = None) -> None:
    """Recalcula el área en di_res_fact y di_res_mov (acotado a `comps_objetivo` cuando se especifica) bajo lock distribuido."""
    target = {str(c) for c in comps_objetivo if c} if comps_objetivo is not None else None
    if target is not None and not target:
        return
    headers_snap = cc.capture_request_headers()
    with lj.with_lock(
        "refrescar_areas",
        wait_sec=5.0,
        busy_msg="Otro proceso está recalculando áreas. Intente en unos segundos.",
        headers_snapshot=headers_snap,
    ):
        A = Areas()
        entries = LH.refresh_manifest(force=True, headers_snapshot=headers_snap)
        um_map = {int(r["aux_id"]): r["usuario"] for r in listar_usu_manual()}
        any_changed = False

        # di_res_fact por partición (compañía)
        rf_parts = [e["particion"] for e in entries.values() if e["tabla"] == "di_res_fact"]
        if target is not None:
            rf_parts = [p for p in rf_parts if p in target]
        for comp in rf_parts:
            rows = LH.query_dicts("SELECT * FROM di_res_fact", tablas=["di_res_fact"], particiones_por_tabla={"di_res_fact": [comp]}, headers_snapshot=headers_snap)
            changed = False
            for r in rows:
                na = A[r.get("usuario")]
                if str(r.get("area") or "") != na:
                    r["area"] = na
                    changed = True
            if changed:
                LH.write_partition("di_res_fact", comp, rows, bump=False, headers_snapshot=headers_snap)
                any_changed = True

        # di_res_mov por bucket determinista (b0..bN-1)
        rm_parts = sorted({e["particion"] for e in entries.values() if e["tabla"] == "di_res_mov"})
        if target is not None:
            target_buckets = {res_mov_bucket(c) for c in target}
            rm_parts = [p for p in rm_parts if p in target_buckets]
        if rm_parts:
            if target is not None:
                _c2u, _nom, cods_map = unidades()
                cods_filt = sorted({c_ for u_ in target for c_ in (cods_map.get(u_) or [u_])})
                ph = ",".join("?" * len(cods_filt))
                aux_u = {
                    int(r[0]): str(r[1] or "")
                    for r in LH.query_tuples(f"SELECT id, usuario FROM di_aux WHERE compania IN ({ph})", cods_filt, tablas=["di_aux"], headers_snapshot=headers_snap)
                }
            else:
                aux_u = {
                    int(r[0]): str(r[1] or "")
                    for r in LH.query_tuples("SELECT id, usuario FROM di_aux", tablas=["di_aux"], headers_snapshot=headers_snap)
                }
            for b in rm_parts:
                with lj.with_lock(
                    f"bucket:di_res_mov:{b}",
                    wait_sec=15.0,
                    busy_msg="Otro proceso está actualizando movimientos en el mismo segmento. Intente en unos segundos.",
                    headers_snapshot=headers_snap,
                ):
                    LH.refresh_manifest(force=True, headers_snapshot=headers_snap)
                    rows = LH.query_dicts("SELECT * FROM di_res_mov", tablas=["di_res_mov"], particiones_por_tabla={"di_res_mov": [b]}, headers_snapshot=headers_snap)
                    changed = False
                    for r in rows:
                        if target is not None and str(r.get("compania") or "") not in target:
                            continue
                        aid = int(r["aux_id"])
                        na = A[um_map.get(aid, aux_u.get(aid, ""))]
                        if str(r.get("area") or "") != na:
                            r["area"] = na
                            changed = True
                    if changed:
                        LH.write_partition("di_res_mov", b, rows, bump=False, headers_snapshot=headers_snap)
                        any_changed = True
        if any_changed:
            LH.bump_version(headers_snapshot=headers_snap)


def guardar_usuarios(filas: List[Dict[str, Any]], usuario: str) -> Dict[str, Any]:
    iniciar()
    L, vistos = [], set()
    for f in filas or []:
        u = dom.ukey(f.get("usuario"))
        if not u:
            continue
        if u in vistos:
            raise ValueError(f"El usuario {u} está repetido")
        vistos.add(u)
        L.append({
            "usuario": u,
            "nombre": dom._txt(f.get("nombre")),
            "area": dom._txt(f.get("area")).upper(),
            "actualizado_por": usuario,
            "actualizado_en": dom.ahora(),
        })
    _sync_catalog("di_usuarios", "usuario", L)
    refrescar_areas()
    return {"ok": True, "n": len(L)}


def asignar_usuario(ids: List[Any], usuario_mov_: str, usuario: str) -> Dict[str, Any]:
    iniciar()
    clean_ids = [int(x) for x in (ids or []) if str(x).strip().lstrip("-").isdigit()]
    if not clean_ids:
        raise ValueError("Escoja al menos un movimiento")
    u = dom.ukey(usuario_mov_)
    A = Areas()
    if u and not A[u]:
        raise ValueError(f"El usuario {u} no tiene área en la Base de usuarios (Control › Parámetros)")
    ex_rows = cc.zcql_fetch_all("lh_usu_manual", "*")
    ex_map = {int(float(r["aux_id"])): str(r["ROWID"]) for r in ex_rows if r.get("aux_id") is not None}
    if u:
        to_ins, to_upd = [], []
        for aid in clean_ids:
            rec = {"aux_id": aid, "usuario": u, "asignado_por": usuario, "asignado_en": dom.ahora()}
            if aid in ex_map:
                to_upd.append({"ROWID": ex_map[aid], **rec})
            else:
                to_ins.append(rec)
        if to_upd:
            cc.update_rows("lh_usu_manual", to_upd)
        if to_ins:
            cc.insert_rows("lh_usu_manual", to_ins)
    else:
        del_rids = [ex_map[aid] for aid in clean_ids if aid in ex_map]
        if del_rids:
            cc.delete_by_rowids("lh_usu_manual", del_rids)
    _bump_ds()
    # Acotar refrescar_areas únicamente a la(s) compañía(s) a las que pertenecen los movimientos reasignados
    ph = ",".join("?" * len(clean_ids))
    c2u = unidades()[0]
    afectadas = {
        c2u.get(str(r[0]), str(r[0]))
        for r in LH.query_tuples(f"SELECT DISTINCT compania FROM di_aux WHERE id IN ({ph})", clean_ids, tablas=["di_aux"])
        if r[0]
    }
    afectadas.update(
        str(r[0])
        for r in LH.query_tuples(f"SELECT DISTINCT compania FROM di_res_mov WHERE aux_id IN ({ph})", clean_ids, tablas=["di_res_mov"])
        if r[0]
    )
    if afectadas:
        refrescar_areas(comps_objetivo=afectadas)
    return {"ok": True, "n": len(clean_ids), "area": A[u] if u else ""}


# ------------------------------------------------------------------ Compañías y unidades (NIT matriz)
def unidades() -> Tuple[Dict[str, str], Dict[str, str], Dict[str, List[str]]]:
    """(código -> unidad, unidad -> nombre, unidad -> [códigos])."""
    c2u: Dict[str, str] = {}
    nom: Dict[str, str] = {}
    cods: Dict[str, List[str]] = defaultdict(list)
    for r in _ds_cached("di_companias"):
        co = str(r.get("compania") or "")
        if not co:
            continue
        nt = str(r.get("nit") or "")
        u = dom.canon_nit(nt) if nt else co
        c2u[co] = u
        if co not in cods[u]:
            cods[u].append(co)
        nm = str(r.get("nombre_matriz") or r.get("nombre") or "")
        nom.setdefault(u, nm)
        if not nom[u] and nm:
            nom[u] = nm
    for (k,) in LH.query_tuples(
        "SELECT DISTINCT compania FROM di_aux UNION SELECT DISTINCT compania FROM di_erp",
        tablas=["di_aux", "di_erp"],
    ):
        ks = str(k or "")
        if ks and ks not in c2u:
            c2u[ks] = ks
            cods[ks].append(ks)
            nom.setdefault(ks, "")
    return c2u, nom, cods


def uni(x: Any) -> str:
    d = dom.dig(dom._txt(x))
    if len(d) > 5:
        return dom.canon_nit(d)
    k = dom.cia(x)
    for r in _ds_cached("di_companias"):
        if str(r.get("compania") or "") == k and r.get("nit"):
            return dom.canon_nit(r["nit"])
    return k


def companias() -> Dict[str, Any]:
    iniciar()
    R: Dict[str, Dict[str, Any]] = {}
    for r in _ds_cached("di_companias"):
        co = str(r.get("compania") or "")
        if not co:
            continue
        R[co] = {
            "compania": co,
            "nombre": str(r.get("nombre") or ""),
            "nit": str(r.get("nit") or ""),
            "nombre_matriz": str(r.get("nombre_matriz") or ""),
            "factor": float(r.get("factor") if r.get("factor") not in (None, "") else 1.0),
            "docs_factor": str(r.get("docs_factor") or ""),
        }
    for (k,) in LH.query_tuples(
        "SELECT DISTINCT compania FROM di_aux UNION SELECT DISTINCT compania FROM di_erp",
        tablas=["di_aux", "di_erp"],
    ):
        ks = str(k or "")
        if ks:
            R.setdefault(ks, {"compania": ks, "nombre": "", "nit": "", "nombre_matriz": "", "factor": 1.0, "docs_factor": ""})
    return {"companias": sorted(R.values(), key=lambda x: (x["nit"] or "~", x["compania"]))}


def guardar_companias(filas: List[Dict[str, Any]], usuario: str) -> Dict[str, Any]:
    iniciar()
    L, vistos = [], set()
    for f in filas or []:
        k = dom.cia(f.get("compania"))
        if not k:
            continue
        if k in vistos:
            raise ValueError(f"La compañía {k} está repetida")
        fa = dom.num(f.get("factor")) if dom._txt(f.get("factor")) else 1.0
        if fa > 1.5:
            fa = fa / 100.0
        if not (0 < fa <= 1):
            raise ValueError(f"Compañía {k}: el factor debe estar entre 0 y 100 %")
        docs = " ".join(x.upper() for x in re.split(r"[\s,;]+", dom._txt(f.get("docs_factor"))) if x)
        if fa < 1 and not docs:
            raise ValueError(f"Compañía {k}: indique los tipos de documento a los que aplica el factor (ej. RR FX)")
        vistos.add(k)
        L.append({
            "compania": k,
            "nombre": dom._txt(f.get("nombre")),
            "nit": dom.nit(f.get("nit")),
            "nombre_matriz": dom._txt(f.get("nombre_matriz")),
            "factor": fa,
            "docs_factor": docs,
            "actualizado_por": usuario,
            "actualizado_en": dom.ahora(),
        })
    _sync_catalog("di_companias", "compania", L)
    return {"ok": True, **companias()}


def mapa_nit() -> Dict[str, str]:
    M: Dict[str, str] = {}
    for r in _ds_cached("di_companias"):
        nt = str(r.get("nit") or "")
        if nt:
            u = dom.canon_nit(nt)
            M[u] = u
            M[nt] = u
    return M


# ------------------------------------------------------------------ Conceptos y Tratamiento Fiscal
def conceptos() -> Dict[str, Any]:
    iniciar()
    rows = [
        {
            "concepto": str(r.get("concepto") or ""),
            "descripcion": str(r.get("descripcion") or ""),
            "orden": int(float(r.get("orden") or 0)),
        }
        for r in _ds_cached("di_conceptos")
        if r.get("concepto")
    ]
    rows.sort(key=lambda x: (x["orden"], x["concepto"]))
    return {"conceptos": rows}


def guardar_conceptos(filas: List[Dict[str, Any]], usuario: str) -> Dict[str, Any]:
    iniciar()
    L, vistos = [], set()
    for idx, f in enumerate(filas or [], 1):
        k = " ".join(dom._txt(f.get("concepto")).split())[:80]
        if not k:
            continue
        if k.upper() in vistos:
            raise ValueError(f"El concepto «{k}» está repetido")
        vistos.add(k.upper())
        L.append({
            "concepto": k,
            "descripcion": dom._txt(f.get("descripcion"))[:300],
            "orden": int(dom.num(f.get("orden")) or idx),
            "actualizado_por": usuario,
            "actualizado_en": dom.ahora(),
        })
    _sync_catalog("di_conceptos", "concepto", L)
    return {"ok": True, **conceptos()}


def fiscal() -> Dict[str, Any]:
    iniciar()
    rows = [
        {
            "prefijo": str(r.get("prefijo") or ""),
            "compania": str(r.get("compania") or ""),
            "descripcion": str(r.get("descripcion") or ""),
            "pct_ajuste": float(r.get("pct_ajuste") or 0),
            "no_facturable": str(r.get("no_facturable") or ""),
            "depurar": int(float(r.get("depurar") if r.get("depurar") not in (None, "") else 1)),
        }
        for r in _ds_cached("di_fiscal")
        if r.get("prefijo")
    ]
    rows.sort(key=lambda x: (x["prefijo"], x["compania"]))
    return {"fiscal": rows}


def guardar_fiscal(filas: List[Dict[str, Any]], usuario: str) -> Dict[str, Any]:
    iniciar()
    L, vistos = [], set()
    for f in filas or []:
        p = dom.dig(f.get("prefijo"))
        if not p:
            continue
        co = dom.cia(f.get("compania")) if dom._txt(f.get("compania")) else ""
        if (p, co) in vistos:
            raise ValueError(f"La cuenta {p}{' de la compañía ' + co if co else ''} está repetida")
        vistos.add((p, co))
        pct = dom.num(f.get("pct_ajuste")) or 0.0
        if not 0 <= pct <= 100:
            raise ValueError(f"El % de ajuste de {p} debe estar entre 0 y 100")
        nf = {"todo": "todo", "lonofacturado": "no_facturado", "nofacturado": "no_facturado", "no_facturado": "no_facturado"}.get(
            re.sub(r"[^a-z_]", "", dom._txt(f.get("no_facturable")).lower().replace(" ", "")), ""
        )
        dep = f.get("depurar", 1)
        dep = 0 if str(dep).strip().lower() in ("0", "false", "no", "") else 1
        L.append({
            "key_fiscal": f"{p}|{co}",
            "prefijo": p,
            "compania": co,
            "descripcion": dom._txt(f.get("descripcion")),
            "pct_ajuste": pct,
            "no_facturable": nf,
            "depurar": dep,
            "actualizado_por": usuario,
            "actualizado_en": dom.ahora(),
        })
    _sync_catalog("di_fiscal", "key_fiscal", L)
    return {"ok": True, "n": len(L)}


def guardar_ajuste_fe(unidad: str, periodo: str, compania: str, cuenta: str, aumento: Any, ajuste: Any, observacion: str, usuario: str) -> Dict[str, Any]:
    iniciar()
    u = uni(unidad) if unidad else "*"
    if not dom._txt(cuenta):
        raise ValueError("Falta la cuenta")
    a, j, o = dom.num(aumento) or 0.0, dom.num(ajuste) or 0.0, dom._txt(observacion)
    if (a or j) and not o:
        raise ValueError("Escriba la observación del ajuste")
    key_aj = f"{u}|{periodo}|{compania}|{cuenta}"
    ex = cc.zcql_query(f"SELECT ROWID FROM di_fiscal_aj WHERE key_aj={cc.zcql_escape(key_aj)} LIMIT 1", primary_table="di_fiscal_aj")
    if not a and not j and not o:
        if ex:
            cc.delete_by_rowids("di_fiscal_aj", [ex[0]["ROWID"]])
    else:
        rec = {
            "key_aj": key_aj, "unidad": u, "periodo": periodo, "compania": compania,
            "cuenta": cuenta, "aumento": a, "ajuste": j, "observacion": o, "usuario": usuario, "fecha": dom.ahora(),
        }
        if ex:
            cc.update_row("di_fiscal_aj", {"ROWID": str(ex[0]["ROWID"]), **rec})
        else:
            cc.insert_row("di_fiscal_aj", rec)
    _bump_ds()
    return {"ok": True}


# ------------------------------------------------------------------ Tablas interactivas ligeras (lh_manual, lh_usu_manual, di_runs)
def listar_manual(comp: Optional[str] = None) -> List[Dict[str, Any]]:
    rows = _ds_cached("lh_manual")
    out = [
        {
            "ROWID": str(r.get("ROWID") or ""),
            "aux_id": int(float(r.get("aux_id") or 0)),
            "compania": str(r.get("compania") or ""),
            "factura": str(r.get("factura") or ""),
            "usuario": str(r.get("usuario") or ""),
            "creado_en": str(r.get("creado_en") or ""),
            "observacion": str(r.get("observacion") or ""),
            "factor": float(r.get("factor") or 0.0),
        }
        for r in rows
        if r.get("aux_id") not in (None, "")
    ]
    return [r for r in out if r["compania"] == comp] if comp else out


def listar_usu_manual() -> List[Dict[str, Any]]:
    return [
        {
            "ROWID": str(r.get("ROWID") or ""),
            "aux_id": int(float(r.get("aux_id") or 0)),
            "usuario": str(r.get("usuario") or ""),
            "asignado_por": str(r.get("asignado_por") or ""),
            "asignado_en": str(r.get("asignado_en") or ""),
        }
        for r in _ds_cached("lh_usu_manual")
        if r.get("aux_id") not in (None, "")
    ]


def listar_runs() -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    for r in _ds_cached("di_runs"):
        co = str(r.get("compania") or "")
        if not co:
            continue
        cur = out.get(co)
        if cur is None or str(r.get("ejecutado_en") or "") >= str(cur.get("ejecutado_en") or ""):
            out[co] = {
                "ROWID": str(r.get("ROWID") or ""),
                "run_id": str(r.get("run_id") or ""),
                "compania": co,
                "usuario": str(r.get("usuario") or ""),
                "ejecutado_en": str(r.get("ejecutado_en") or ""),
                "resumen": str(r.get("resumen") or "{}"),
                "estado": str(r.get("estado") or "ACTIVO"),
            }
    return out


def small_tables_for_duckdb() -> Dict[str, Tuple[List[Dict[str, Any]], List[Tuple[str, str]]]]:
    """Prepara di_manual y di_usu_manual desde caché L1 para unirlas en DuckDB en < 5 ms."""
    return {
        "di_manual": (listar_manual(), SMALL_VIEW_SCHEMAS["di_manual"]),
        "di_usu_manual": (listar_usu_manual(), SMALL_VIEW_SCHEMAS["di_usu_manual"]),
    }


# ------------------------------------------------------------------ Importación y plantillas de parámetros
def leer_param(tabla: str, archivo, nombre: str) -> Dict[str, Any]:
    if tabla == "puc":
        T = dom.leer_tabla(archivo, nombre, ["CODIGO", "NOMBRE"])
        if T is None:
            raise ValueError("El archivo debe traer las columnas CODIGO · NOMBRE (y NIVEL si lo tiene)")
        out = []
        for r in T:
            t = dom.cod_puc(r.get("CODIGO"), r.get("NIVEL"))
            if dom.dig(t):
                out.append({"codigo": dom.dig(t), "nombre": dom._txt(r.get("NOMBRE")).upper(), "nivel": dom.nivel_txt(r.get("NIVEL"), t)})
        return {"filas": out}
    if tabla == "usuarios":
        T = dom.leer_tabla(archivo, nombre, ["USUARIO", "AREA"])
        if T is None:
            raise ValueError("El archivo debe traer las columnas USUARIO · NOMBRE · AREA")
        return {
            "filas": [
                {"usuario": dom._txt(r.get("USUARIO")).upper(), "nombre": dom._txt(r.get("NOMBRE")), "area": dom._txt(r.get("AREA"))}
                for r in T if dom._txt(r.get("USUARIO"))
            ]
        }
    T = dom.leer_tabla(archivo, nombre, ["CODIGOCOMPANIA", "NIT"])
    if T is None:
        raise ValueError("El archivo debe traer las columnas NIT · NOMBRE_MATRIZ · CODIGO_COMPANIA · NOMBRE_COMPANIA · FACTOR · DOCS_FACTOR")
    return {
        "filas": [
            {
                "compania": dom.cia(r.get("CODIGOCOMPANIA")),
                "nombre": dom._txt(r.get("NOMBRECOMPANIA") or r.get("NOMBRE")),
                "nit": dom.nit(r.get("NIT")),
                "nombre_matriz": dom._txt(r.get("NOMBREMATRIZ")),
                "factor": dom.num(r.get("FACTOR")) or 1,
                "docs_factor": dom._txt(r.get("DOCSFACTOR")),
            }
            for r in T if dom._txt(r.get("CODIGOCOMPANIA"))
        ]
    }


def plantilla_param(tabla: str) -> Tuple[str, bytes]:
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill

    wb = Workbook()
    ws = wb.active
    if tabla == "puc":
        ws.title = "PUC"
        ws.append(["CODIGO", "NOMBRE", "NIVEL"])
        P, NV = mapa_puc(), niveles_puc()
        cu = sorted({
            str(r[0]).strip()
            for r in LH.query_tuples("SELECT DISTINCT cuenta_contable FROM di_aux", tablas=["di_aux"])
            if dom.dig(r[0])
        })
        cods = {k: NV.get(k) or dom.nivel_puc(k) for k in P}
        for t in cu:
            if t.startswith("8"):
                a, _, b = t.partition(".")
                b = dom.dig(b)
                for pre, nv in ((a, "Clase"), (a + "." + b[:2], "Cuenta"), (a + "." + b[:4], "Subcuenta")):
                    if dom.dig(pre) and (pre == a or len(dom.dig(pre)) > len(dom.dig(a))):
                        cods.setdefault(dom.dig(pre), nv)
            else:
                k = dom.dig(t)
                for n in (1, 2, 4, 6):
                    cods.setdefault(k[:n], dom.nivel_puc(k[:n]))
        for k in sorted(cods):
            ws.append([k, P.get(k, ""), cods[k]])
        guia = ["Plan Único de Cuentas: código, nombre y nivel."]
    elif tabla == "usuarios":
        ws.title = "Usuarios"
        ws.append(["USUARIO", "NOMBRE", "AREA"])
        for x in usuarios()["usuarios"]:
            ws.append([x["usuario"], x["nombre"], x["area"]])
        guia = ["USUARIO: como sale en el auxiliar (USUARIO_CREACION) y ERP. AREA: área encargada."]
    else:
        ws.title = "Compañías"
        ws.append(["NIT", "NOMBRE_MATRIZ", "CODIGO_COMPANIA", "NOMBRE_COMPANIA", "FACTOR", "DOCS_FACTOR"])
        for x in companias()["companias"]:
            ws.append([x["nit"], x.get("nombre_matriz") or "", x["compania"], x["nombre"], x["factor"], x["docs_factor"]])
        guia = ["Un NIT (matriz que factura ante la DIAN) agrupa varios códigos de compañía."]
    for c_ in ws[1]:
        c_.font = Font(bold=True, color="FFFFFF")
        c_.fill = PatternFill("solid", fgColor="0A2A5E")
    for col in "ABCDEF":
        ws.column_dimensions[col].width = 26
    g = wb.create_sheet("Guía")
    for t in guia:
        g.append([t])
    g.column_dimensions["A"].width = 110
    b = io.BytesIO()
    wb.save(b)
    return f"Plantilla_{ {'usuarios': 'Usuarios_area', 'puc': 'PUC'}.get(tabla, 'Companias') }_DIAN.xlsx", b.getvalue()
