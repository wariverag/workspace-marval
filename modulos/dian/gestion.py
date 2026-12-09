"""Gestión de observaciones híbrida: histórico en Stratus (di_gestion_base.parquet) + delta en Data Store (di_gestion)."""
import threading
import uuid
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple

from core import catalyst_client as cc
from core import locks_jobs as lj
from modulos.dian import catalogos as cat
from modulos.dian import dominio as dom
from modulos.dian.schema import LH, res_mov_bucket

_GEST_LOCK = threading.Lock()
_GEST_CACHE: Dict[str, Tuple[str, Dict[Tuple[str, str, str], List[Dict[str, Any]]]]] = {}


def invalidar_gestion() -> None:
    with _GEST_LOCK:
        _GEST_CACHE.clear()


def _cargar_todas_gestiones() -> List[Dict[str, Any]]:
    """Une el histórico en Parquet (di_gestion_base) con el delta reciente en Data Store (di_gestion)."""
    base = LH.query_dicts("SELECT * FROM di_gestion_base ORDER BY id", tablas=["di_gestion_base"])
    delta_raw = cc.zcql_fetch_all("di_gestion", "*")
    delta: List[Dict[str, Any]] = []
    max_id = max((int(r.get("id") or 0) for r in base), default=0)
    for idx, r in enumerate(delta_raw, start=1):
        rid = str(r.get("ROWID") or "")
        gid = int(rid) if rid.isdigit() else (max_id + idx)
        delta.append({
            "id": gid,
            "ROWID": rid,
            "compania": str(r.get("compania") or ""),
            "tipo": str(r.get("tipo") or ""),
            "clave": str(r.get("clave") or ""),
            "area": str(r.get("area") or ""),
            "texto": str(r.get("texto") or ""),
            "usuario": str(r.get("usuario") or ""),
            "creado_en": str(r.get("creado_en") or ""),
            "causal": str(r.get("causal") or ""),
            "concepto": str(r.get("concepto") or ""),
        })
    delta.sort(key=lambda x: (x["creado_en"], x["id"]))
    return base + delta


def gest_map(comp: Optional[str] = None) -> Dict[Tuple[str, str, str], List[Dict[str, Any]]]:
    """Mapa (compania, tipo, clave) -> lista ordenada de gestiones (cacheado por firma Lakehouse+DS)."""
    firma = LH.firma_estado()
    with _GEST_LOCK:
        hit = _GEST_CACHE.get("all")
        if hit is not None and hit[0] == firma:
            G = hit[1]
        else:
            G = None
    if G is None:
        built: Dict[Tuple[str, str, str], List[Dict[str, Any]]] = defaultdict(list)
        for r in _cargar_todas_gestiones():
            built[(r["compania"], r["tipo"], r["clave"])].append(r)
        G = dict(built)
        with _GEST_LOCK:
            _GEST_CACHE["all"] = (firma, G)
    if not comp:
        return G
    return {k: v for k, v in G.items() if k[0] == comp}


def _concepto_valido(k: str) -> str:
    k = " ".join(dom._txt(k).split())
    if not k:
        return ""
    for r in cat.conceptos()["conceptos"]:
        if r["concepto"].upper() == k.upper():
            return r["concepto"]
    raise ValueError(f"El concepto «{k}» no está en Control › Parámetros › Conceptos de gestión")


def registrar_nota_sistema(comp: str, tipo: str, clave: str, texto: str, usuario: str, area: str = "", causal: str = "", concepto: str = "") -> None:
    cc.insert_row(
        "di_gestion",
        {
            "compania": comp,
            "tipo": tipo,
            "clave": str(clave),
            "area": area,
            "texto": texto[:500],
            "usuario": usuario,
            "creado_en": dom.ahora(),
            "causal": causal[:80],
            "concepto": concepto[:80],
            "batch_uuid": uuid.uuid4().hex[:10],
        },
    )
    cat._bump_ds()
    invalidar_gestion()


def gestion(comp: str, tipo: str, claves: List[Any], texto: str, usuario: str, causal: str = "", concepto: str = "") -> Dict[str, Any]:
    cat.iniciar()
    comp = cat.uni(comp)
    t = " ".join(dom._txt(texto).split())[:500]
    ca = dom._txt(causal)[:80]
    co = _concepto_valido(concepto)
    if tipo not in ("factura", "mov") or not claves or (not t and not ca and not co):
        raise ValueError("Escriba una observación o seleccione una causal / concepto")
    ahora = dom.ahora()
    bid = uuid.uuid4().hex[:10]
    claves_s = [str(k) for k in claves]

    # Resolver área de cada clave desde los resultados en Parquet
    area_map: Dict[str, str] = {}
    if tipo == "factura":
        rows = LH.query_dicts(
            "SELECT factura, area FROM di_res_fact WHERE compania=?",
            [comp],
            tablas=["di_res_fact"],
            particiones_por_tabla={"di_res_fact": [comp]},
        )
        area_map = {str(r["factura"]): str(r.get("area") or "") for r in rows}
    else:
        rows = LH.query_dicts(
            "SELECT aux_id, area FROM di_res_mov WHERE compania=?",
            [comp],
            tablas=["di_res_mov"],
            particiones_por_tabla={"di_res_mov": [res_mov_bucket(comp)]},
        )
        area_map = {str(r["aux_id"]): str(r.get("area") or "") for r in rows}

    to_ins = [
        {
            "compania": comp,
            "tipo": tipo,
            "clave": cl,
            "area": area_map.get(cl, ""),
            "texto": t or co or ca,
            "usuario": usuario,
            "creado_en": ahora,
            "causal": ca,
            "concepto": co,
            "batch_uuid": bid,
        }
        for cl in claves_s
    ]
    cc.insert_rows("di_gestion", to_ins)
    cat._bump_ds()
    invalidar_gestion()
    return {"ok": True, "n": len(to_ins)}


def gnf_importar(archivo, usuario: str) -> Dict[str, Any]:
    """Importa el Excel de Gestión de No facturados (validación todo o nada)."""
    from openpyxl import load_workbook
    cat.iniciar()
    try:
        wb = load_workbook(archivo, read_only=True, data_only=True)
    except Exception:
        raise ValueError("No se pudo leer el archivo. Use el Excel que descarga esta pantalla.")
    ws = wb["No facturados"] if "No facturados" in wb.sheetnames else wb.worksheets[0]
    F = list(ws.iter_rows(values_only=True))
    wb.close()
    if not F:
        raise ValueError("El archivo está vacío")
    cab = [dom._cab(x) for x in F[0]]
    try:
        iI, iC, iO = cab.index(dom._cab("ID")), cab.index(dom._cab("Concepto")), cab.index(dom._cab("Observación"))
    except ValueError:
        raise ValueError("El archivo debe traer las columnas ID, Concepto y Observación (use el Excel que descarga esta pantalla)")

    CN = {r["concepto"].upper(): r["concepto"] for r in cat.conceptos()["conceptos"]}
    pend_rows = LH.query_dicts(
        "SELECT aux_id, compania, area FROM di_res_mov WHERE estado='No facturado' AND COALESCE(etapa,'')=''",
        tablas=["di_res_mov"],
    )
    P = {int(r["aux_id"]): str(r["compania"]) for r in pend_rows}
    A = {int(r["aux_id"]): str(r.get("area") or "") for r in pend_rows}
    G = gest_map()

    err, ok, igual = [], [], 0
    for i, r in enumerate(F[1:], 2):
        val = lambda j: r[j] if j < len(r) else None
        idv, k, o = val(iI), " ".join(dom._txt(val(iC)).split()), " ".join(dom._txt(val(iO)).split())[:500]
        if idv in (None, "") or (not k and not o):
            continue
        try:
            aid = int(float(idv))
        except (TypeError, ValueError):
            err.append(f"Fila {i}: ID «{idv}» no válido")
            continue
        if k and k.upper() not in CN:
            err.append(f"Fila {i}: el concepto «{k}» no está en Conceptos de gestión")
            continue
        if aid not in P:
            err.append(f"Fila {i}: el movimiento {aid} ya no está pendiente (no facturado)")
            continue
        k = CN.get(k.upper(), "")
        g = (G.get((P[aid], "mov", str(aid))) or [None])[-1] or {}
        if (g.get("concepto") or "") == k and ((g.get("texto") or "") == o or (not o and (g.get("texto") or "") in ("", k))):
            igual += 1
            continue
        ok.append((P[aid], aid, k, o))

    if err:
        raise ValueError("No se importó nada. Corrija y vuelva a importar:\n" + "\n".join(err[:20]) + (f"\n… y {len(err) - 20} más" if len(err) > 20 else ""))

    if ok:
        ahora = dom.ahora()
        bid = uuid.uuid4().hex[:10]
        cc.insert_rows(
            "di_gestion",
            [
                {
                    "compania": cu, "tipo": "mov", "clave": str(aid), "area": A.get(aid, ""),
                    "texto": o or k, "usuario": usuario, "creado_en": ahora, "causal": "", "concepto": k, "batch_uuid": bid,
                }
                for cu, aid, k, o in ok
            ],
        )
        cat._bump_ds()
        invalidar_gestion()
    return {"ok": True, "n": len(ok), "sin_cambio": igual}


def compactar_gestion() -> Dict[str, Any]:
    """Compacta el delta de Data Store (di_gestion) hacia Stratus (di_gestion_base.parquet) bajo lock distribuido."""
    headers_snap = cc.capture_request_headers()
    with lj.with_lock(
        "compactar:di_gestion",
        busy_msg="Ya hay una compactación de gestión en curso. Espere unos segundos.",
        headers_snapshot=headers_snap,
    ):
        delta_raw = cc.zcql_fetch_all("di_gestion", "*", headers_snapshot=headers_snap)
        if not delta_raw:
            return {"ok": True, "compactadas": 0, "total_base": 0}
        LH.refresh_manifest(force=True, headers_snapshot=headers_snap)
        base = LH.query_dicts("SELECT * FROM di_gestion_base ORDER BY id", tablas=["di_gestion_base"], headers_snapshot=headers_snap)
        next_id = max((int(r.get("id") or 0) for r in base), default=0) + 1
        rids = []
        for r in delta_raw:
            if r.get("ROWID"):
                rids.append(r["ROWID"])
            base.append({
                "id": next_id,
                "compania": str(r.get("compania") or ""),
                "tipo": str(r.get("tipo") or ""),
                "clave": str(r.get("clave") or ""),
                "area": str(r.get("area") or ""),
                "texto": str(r.get("texto") or ""),
                "usuario": str(r.get("usuario") or ""),
                "creado_en": str(r.get("creado_en") or ""),
                "causal": str(r.get("causal") or ""),
                "concepto": str(r.get("concepto") or ""),
            })
            next_id += 1
        LH.write_partition("di_gestion_base", "all", base, bump=True, headers_snapshot=headers_snap)
        if rids:
            cc.delete_by_rowids("di_gestion", rids, headers_snapshot=headers_snap)
        cat._bump_ds()
        invalidar_gestion()
        return {"ok": True, "compactadas": len(delta_raw), "total_base": len(base)}
