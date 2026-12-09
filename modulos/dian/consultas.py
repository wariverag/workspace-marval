"""Consultas analíticas del módulo DIAN ejecutadas con DuckDB sobre Parquet ZSTD en /tmp."""
import datetime
import json
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple

from core import catalyst_client as cc
from modulos.dian import cargas as crg
from modulos.dian import catalogos as cat
from modulos.dian import dominio as dom
from modulos.dian import gestion as gest
from modulos.dian.schema import LH, res_mov_bucket


def _ult_por_unidad(c2u: Dict[str, str]) -> Dict[str, str]:
    U: Dict[str, str] = {}
    for r in cc.zcql_fetch_all("di_cargas", "companias, publicado_en, estado", where="estado='Publicada'"):
        f = str(r.get("publicado_en") or "")
        if not f:
            continue
        try:
            cs = json.loads(r.get("companias") or "[]")
        except Exception:
            cs = []
        for v in cs:
            u = c2u.get(str(v), str(v))
            if f > U.get(u, ""):
                U[u] = f
    return U


def _con_pareja(L: List[Dict[str, Any]], extra: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    por = defaultdict(list)
    for y in extra:
        por[y["contra"]["id"]].append(y)
    out = []
    for x in L:
        out.append(x)
        out.extend(por.pop(x["id"], []))
    return out + [y for v in por.values() for y in v]


def _rf_nf(mes: Optional[str] = None, hasta: Optional[str] = None, compania: str = "", area: str = ""):
    cf, af, cm, am = [], [], [], []
    if mes:
        cf.append("mes=?")
        af.append(mes)
        cm.append("x.mes=?")
        am.append(mes)
    if hasta:
        fh = dom.fin_mes(hasta)
        cf.append("fecha<=?")
        af.append(fh)
        cm.append("x.fecha<=?")
        am.append(fh)
    if compania:
        cf.append("compania=?")
        af.append(compania)
        cm.append("m.compania=?")
        am.append(compania)
    if area:
        cf.append("UPPER(COALESCE(area,''))=?")
        af.append(area.upper())
        cm.append("UPPER(COALESCE(m.area,''))=?")
        am.append(area.upper())
    w = lambda L: (" WHERE " + " AND ".join(L)) if L else ""
    RF = [dom.firmar(r) for r in LH.query_dicts("SELECT * FROM di_res_fact" + w(cf), af, tablas=["di_res_fact"])]
    NF = LH.query_dicts(
        f"""SELECT x.id, m.compania AS compania, x.compania AS codigo, x.fecha, x.an8, x.descripcion_an8,
               x.tipo_documento, x.batch, x.documento, x.cuenta_contable, x.proyecto, x.usuario,
               x.debito, x.credito, (ABS(COALESCE(x.credito,0))-ABS(COALESCE(x.debito,0))) AS ingreso,
               m.estado, m.factura, m.area, m.observacion
            FROM di_aux x JOIN di_res_mov m ON m.aux_id=x.id{w(cm + ["m.estado='No facturado'", "COALESCE(m.etapa,'')=''"])}""",
        am,
        tablas=["di_aux", "di_res_mov"],
    )
    return RF, NF


def _resumen(RF: List[Dict[str, Any]], NF: List[Dict[str, Any]]) -> Dict[str, Any]:
    vd = sum(x["valor_dian"] for x in RF if x["estado"] != "No facturado")
    vf = sum(x["valor_dian"] for x in RF if x["estado"] == "Facturado")
    P = [x for x in RF if x["estado"] in dom.PEND]
    return {
        "facturas": sum(1 for x in RF if x["estado"] != "No facturado"),
        "valor_dian": vd, "facturado": vf, "avance": vf / vd if vd else None,
        "conciliadas": sum(1 for x in RF if x["estado"] == "Facturado"),
        "pendientes": len(P), "valor_pend": sum(abs(x["diferencia"]) for x in P),
        "sin_libros": sum(1 for x in P if x["estado"] == dom.SIN_LIBROS),
        "sin_factura": len(NF), "valor_sin": sum(x["ingreso"] for x in NF),
        "no_autorizadas": sum(1 for x in RF if x["estado"] == "No facturado"),
    }


def _serie_kpi(meses: List[str], hasta: str, area: str = "", compania: str = "", libro: str = "", n: int = 6) -> List[Dict[str, Any]]:
    M = sorted(m for m in meses if hasta == "*" or m <= hasta)[-n:]
    if not M:
        return []
    c2u = cat.unidades()[0]
    u = cat.uni(compania) if compania else ""
    a_ = "" if area == "SIN ÁREA" else (area or "").upper()
    ph = ",".join("?" * len(M))
    an = ",".join("?" * len(dom.ANULES))
    S = {m: {"mes": m, "ingresos": 0.0, "facturado": 0.0, "no_facturado": 0.0, "dian": 0.0} for m in M}

    q1 = (
        f"""SELECT x.mes, x.compania, m.compania, UPPER(COALESCE(m.area,'')),
               CASE WHEN m.estado='Facturado' AND COALESCE(m.etapa,'') IN ({an}) THEN 'a'
                    WHEN m.estado='No facturado' AND COALESCE(m.etapa,'')<>'' THEN 'a'
                    WHEN m.estado='Facturado' THEN 'f'
                    WHEN m.estado='No facturado' THEN 'n'
                    ELSE 'o' END,
               SUM(ABS(COALESCE(x.credito,0))-ABS(COALESCE(x.debito,0)))
            FROM di_aux x LEFT JOIN di_res_mov m ON m.aux_id=x.id
            WHERE x.mes IN ({ph})"""
        + (" AND COALESCE(x.libro,'')=?" if libro else "")
        + " GROUP BY 1,2,3,4,5"
    )
    for mes_, cod, mc, ar, cl, v in LH.query_tuples(q1, list(dom.ANULES) + M + ([libro] if libro else []), tablas=["di_aux", "di_res_mov"]):
        if area and ar != a_:
            continue
        if u and (mc or c2u.get(cod, cod)) != u:
            continue
        r = S[mes_]
        r["ingresos"] += float(v or 0)
        if cl == "f":
            r["facturado"] += float(v or 0)
        elif cl == "n":
            r["no_facturado"] += float(v or 0)

    q2 = f"""SELECT mes, compania, UPPER(COALESCE(area,'')),
                SUM(CASE WHEN LOWER(COALESCE(tipo_doc,'')) LIKE '%nota%cr%' THEN -ABS(valor_dian) ELSE valor_dian END)
             FROM di_res_fact WHERE estado<>'No facturado' AND mes IN ({ph}) GROUP BY 1,2,3"""
    for mes_, cu, ar, v in LH.query_tuples(q2, M, tablas=["di_res_fact"]):
        if area and ar != a_:
            continue
        if u and cu != u:
            continue
        S[mes_]["dian"] += float(v or 0)

    return [{k: (round(v, 2) if isinstance(v, float) else v) for k, v in S[m].items()} for m in M]


def tablero(mes: Optional[str] = None, area: str = "", compania: str = "", libro: str = "") -> Dict[str, Any]:
    cat.iniciar()
    small = cat.small_tables_for_duckdb()
    meses = sorted({
        str(r[0]) for r in LH.query_tuples(
            "SELECT DISTINCT mes FROM di_res_fact WHERE mes<>'' UNION SELECT DISTINCT mes FROM di_aux",
            tablas=["di_res_fact", "di_aux"],
        ) if r[0]
    }, reverse=True)
    todos = mes == "*"
    mes = "*" if todos else (mes if mes in meses else (meses[0] if meses else ""))
    ant = None if todos else next((m for m in meses if m < mes), None)

    c2u, CO, _cods = cat.unidades()
    areas = sorted({u["area"].upper() for u in cat.usuarios()["usuarios"] if u["area"]})
    area = (area or "").upper()
    libro = dom._txt(libro)
    libros = sorted({
        str(r[0]) for r in LH.query_tuples("SELECT DISTINCT libro FROM di_aux WHERE COALESCE(libro,'')<>''", tablas=["di_aux"])
        if r[0]
    })
    G = gest.gest_map()

    def movs(m: Optional[str]) -> List[Dict[str, Any]]:
        if not m:
            return []
        q = (
            """SELECT x.id, m.compania AS compania, x.compania AS codigo, x.fecha, x.an8, x.descripcion_an8,
                  x.tipo_documento, x.documento, x.batch, x.cuenta_contable, x.descripcion_cuenta,
                  x.descripcion_batch, COALESCE(k.usuario, x.usuario) AS usuario, k.usuario AS usuario_manual,
                  x.libro, (ABS(COALESCE(x.credito,0))-ABS(COALESCE(x.debito,0))) AS ingreso,
                  COALESCE(m.estado,'') AS estado, m.factura, m.etapa, m.area, m.observacion
               FROM di_aux x LEFT JOIN di_res_mov m ON m.aux_id=x.id LEFT JOIN di_usu_manual k ON k.aux_id=x.id
               WHERE """
            + ("1=1" if m == "*" else "x.mes=?")
            + (" AND COALESCE(x.libro,'')=?" if libro else "")
        )
        params = ([] if m == "*" else [m]) + ([libro] if libro else [])
        L = LH.query_dicts(q, params, tablas=["di_aux", "di_res_mov"], small_tables=small)
        for x in L:
            x["compania"] = x["compania"] or c2u.get(x["codigo"], x["codigo"])
            dom.recl_info(x)
        return L

    a_ = "" if area == "SIN ÁREA" else area
    en_area = lambda x: not area or (x.get("area") or "").upper() == a_
    M_all = movs(mes)
    MA = [x for x in movs(ant) if en_area(x)]
    M = [x for x in M_all if en_area(x)]

    RF = (
        [
            dom.firmar(r)
            for r in LH.query_dicts(
                "SELECT * FROM di_res_fact WHERE " + ("1=1" if todos else "mes=?") + (" AND UPPER(COALESCE(area,''))=?" if area else ""),
                ([] if todos else [mes]) + ([a_] if area else []),
                tablas=["di_res_fact"],
            )
        ]
        if mes else []
    )
    runs = cat.listar_runs()
    ult = _ult_por_unidad(c2u)
    lista = sorted({x["compania"] for x in M} | {x["compania"] for x in RF}, key=lambda k: CO.get(k) or k)
    U_ = cat.uni(compania) if compania else ""
    if compania:
        M = [x for x in M if x["compania"] == U_]
        MA = [x for x in MA if x["compania"] == U_]
        RF = [x for x in RF if x["compania"] == U_]

    NCU = defaultdict(set)
    for x in M:
        if x.get("factura"):
            NCU[(x["compania"], x["factura"])].add((x.get("descripcion_cuenta") or "").strip() or (x.get("cuenta_contable") or ""))
    for x in RF:
        x["nombre_cuenta"] = ", ".join(sorted(k for k in NCU.get((x["compania"], x["factura"]), ()) if k))
    for x in M:
        x["gestion"] = (G.get((x["compania"], "mov", str(x["id"]))) or [None])[-1]
        x["nombre_compania"] = CO.get(x["compania"], "")
    for x in RF:
        x["gestion"] = (G.get((x["compania"], "factura", x["factura"])) or [None])[-1]
        x["nombre_compania"] = CO.get(x["compania"], "")

    _CL: Dict[int, str] = {}

    def clase(x):
        k = _CL.get(id(x))
        if k is None:
            if x["estado"] == "Facturado" and x.get("etapa") in dom.ANULES:
                k = "anulado"
            elif x["estado"] == "No facturado" and x.get("etapa"):
                k = "anulado"
            elif x["estado"] == "Facturado":
                k = "facturado"
            elif x["estado"] == "Pendiente de análisis":
                k = "diferencia"
            elif x["estado"] == "No facturado":
                k = "no_facturado"
            else:
                k = "sin_ejecutar"
            _CL[id(x)] = k
        return k

    def res(L):
        r = {"ingresos": 0.0, "facturado": 0.0, "diferencia": 0.0, "no_facturado": 0.0, "sin_ejecutar": 0.0, "anulado": 0.0, "n_no_facturado": 0, "n_diferencia": 0}
        for x in L:
            k = clase(x)
            r["ingresos"] += x["ingreso"]
            r[k] += x["ingreso"]
            if k == "no_facturado":
                r["n_no_facturado"] += 1
            if k == "diferencia":
                r["n_diferencia"] += 1
        r["pct"] = r["facturado"] / r["ingresos"] if r["ingresos"] else None
        return r

    K, KA = res(M), res(MA)
    PCTF = {}
    for r in LH.query_dicts("SELECT compania, factura, valor_dian, esperado FROM di_res_fact WHERE estado='Facturado'", tablas=["di_res_fact"]):
        p_ = dom.pct_factura(r)
        if p_ != 100:
            PCTF[(r["compania"], r["factura"])] = p_

    FP = [x for x in RF if x["estado"] in dom.PEND]
    K["dian"] = sum(x["valor_dian"] for x in RF if x["estado"] != "No facturado")
    K["n_dian"] = sum(1 for x in RF if x["estado"] != "No facturado")
    K["notas"] = sum(x["valor_dian"] for x in RF if x.get("nota") and x["estado"] != "No facturado")
    K["facturas_valor"] = sum(x["valor_dian"] for x in RF if not x.get("nota") and x["estado"] != "No facturado")
    K["dif_dian"] = K["dian"] - K["facturado"]
    K["dif_factor"] = sum((x["valor_dian"] or 0) - (x["libros"] or 0) for x in RF if x["estado"] == "Facturado" and dom.pct_factura(x) != 100)
    K["n_notas"] = sum(1 for x in RF if x.get("nota") and x["estado"] != "No facturado")
    K["por_conciliar"] = sum(abs(x["diferencia"]) for x in FP)
    K["n_facturas_pend"] = len(FP)
    K["sin_libros"] = sum(1 for x in FP if x["estado"] == dom.SIN_LIBROS)

    PA = defaultdict(lambda: {"n": 0, "ingresos": 0.0, "n_fact": 0, "facturado": 0.0, "n_no_fact": 0, "no_facturado": 0.0, "con_obs": 0, "sin_obs": 0, "n_dif": 0, "diferencia": 0.0, "anulado": 0.0})
    CU = defaultdict(lambda: {"facturado": 0.0, "no_facturado": 0.0, "otro": 0.0, "anulado": 0.0})
    for x in M:
        k = clase(x)
        ar = (x["area"] or "").upper() or "Sin área"
        p = PA[ar]
        p["n"] += 1
        p["ingresos"] += x["ingreso"]
        if k == "anulado":
            p["anulado"] += x["ingreso"]
        cu = CU[(x["cuenta_contable"] or "", (x.get("descripcion_cuenta") or "").strip(), ar, x.get("codigo") or "")]
        cu["facturado" if k == "facturado" else "no_facturado" if k == "no_facturado" else "anulado" if k == "anulado" else "otro"] += x["ingreso"]
        if k == "facturado":
            p["n_fact"] += 1
            p["facturado"] += x["ingreso"]
            continue
        if k != "no_facturado":
            continue
        p["n_no_fact"] += 1
        p["no_facturado"] += x["ingreso"]
        if not x.get("recl"):
            p["con_obs" if x["gestion"] else "sin_obs"] += 1
    for x in FP:
        p = PA[(x["area"] or "").upper() or "Sin área"]
        p["n_dif"] += 1
        p["diferencia"] += abs(x["diferencia"])

    PCO = defaultdict(lambda: {"n": 0, "valor": 0.0, "n_mov": 0, "n_fact": 0})
    for x in M:
        if clase(x) == "no_facturado" and x["gestion"] and not x.get("recl"):
            q_ = PCO[x["gestion"].get("concepto") or ""]
            q_["n"] += 1
            q_["n_mov"] += 1
            q_["valor"] += x["ingreso"]

    PC = defaultdict(list)
    for x in M:
        PC[x["compania"]].append(x)
    NCO = {c["compania"]: c["nombre"] for c in cat.companias()["companias"]}
    comp = []
    for k in sorted(set(PC) | {x["compania"] for x in RF}):
        r = res(PC.get(k, []))
        ru = runs.get(k)
        est = (
            "Sin ejecutar" if not ru
            else ("Desactualizada" if ult.get(k) and ult[k] > ru["ejecutado_en"]
                  else ("Conciliada" if not r["diferencia"] and not r["no_facturado"] else "Con pendientes"))
        )
        PCC = defaultdict(list)
        for x in PC.get(k, []):
            PCC[x.get("codigo") or k].append(x)
        cods = [{"codigo": c_, "nombre": NCO.get(c_, ""), **res(L_)} for c_, L_ in sorted(PCC.items())]
        comp.append({"compania": k, "nombre": CO.get(k, ""), **r, "estado": est, "codigos": cods})

    VP = crg.validar_proveedor()
    al = []
    if VP["hay_proveedor"] and VP.get("n_diferencias"):
        al.append({"tipo": "warn", "titulo": f"{VP['n_diferencias']} factura(s) del proveedor no coinciden con la DIAN", "ruta": "di-rprov"})
    sin = [x["compania"] for x in comp if x["estado"] in ("Sin ejecutar", "Desactualizada")]
    if sin:
        al.append({"tipo": "info", "titulo": f"{len(sin)} compañía(s) con datos sin conciliar o desactualizadas", "txt": ", ".join(CO.get(k) or k for k in sin[:6]), "ruta": "di-conc"})

    pend = sorted([x for x in M if clase(x) in ("no_facturado", "diferencia")], key=lambda x: -abs(x["ingreso"]))
    NFA = LH.query_dicts(
        """SELECT x.id, m.compania AS compania, x.compania AS codigo, x.fecha, x.mes, x.an8, x.descripcion_an8,
              x.tipo_documento, x.documento, x.batch, x.cuenta_contable, x.descripcion_cuenta, x.descripcion_batch,
              COALESCE(k.usuario, x.usuario) AS usuario, k.usuario AS usuario_manual, x.libro,
              (ABS(COALESCE(x.credito,0))-ABS(COALESCE(x.debito,0))) AS ingreso, m.estado, m.factura, m.etapa, m.area, m.observacion
           FROM di_res_mov m JOIN di_aux x ON x.id=m.aux_id LEFT JOIN di_usu_manual k ON k.aux_id=x.id
           WHERE m.estado='No facturado' AND COALESCE(m.etapa,'')=''""",
        tablas=["di_res_mov", "di_aux"],
        small_tables=small,
    )
    IX = defaultdict(list)
    for y in NFA:
        if abs(y["ingreso"] or 0) > 0.005:
            IX[(y["codigo"], str(y["an8"] or ""), str(y["cuenta_contable"] or ""), round(abs(y["ingreso"]), 2))].append(y)
    idP = {x["id"] for x in pend}
    extra, n_val = [], 0
    for x in [x for x in pend if x["estado"] == "No facturado" and not x.get("etapa")]:
        cs = [
            y for y in IX.get((x["codigo"], str(x["an8"] or ""), str(x["cuenta_contable"] or ""), round(abs(x["ingreso"] or 0), 2)), [])
            if y["id"] != x["id"] and (y["ingreso"] > 0) != (x["ingreso"] > 0)
        ]
        if not cs:
            continue

        def d_(y, x=x):
            try:
                return abs((datetime.datetime.strptime(str(y["fecha"])[:10], "%Y-%m-%d") - datetime.datetime.strptime(str(x["fecha"])[:10], "%Y-%m-%d")).days)
            except (TypeError, ValueError):
                return 9999

        y = min(cs, key=d_)
        dd = d_(y)
        if not (dom.es_libro_aa(x.get("libro")) and dom.es_libro_aa(y.get("libro"))):
            por = f"Libro {x.get('libro') or '—'} / {y.get('libro') or '—'}: las anulaciones solo se compensan en el libro AA"
        elif dd > dom.DIAS_ANUL:
            por = f"{dd} días entre uno y otro: el Conciliador compensa hasta {dom.DIAS_ANUL} días"
        else:
            por = "Cumple la regla: ejecute de nuevo el Conciliador con «Anulaciones y reclasificaciones»"
        x["contra"] = {"id": y["id"], "doc": f"{y['tipo_documento'] or ''} {y['documento'] or ''}".strip(), "batch": y["batch"], "fecha": y["fecha"], "area": y["area"] or "", "valor": y["ingreso"], "por": por, "visible": y["id"] in idP}
        n_val += 1
        if y["id"] not in idP and (not compania or y["compania"] == U_):
            y["contrapartida"] = True
            y["otra_area"] = bool(area) and (y["area"] or "").upper() != area
            y["otro_mes"] = not todos and y.get("mes") != mes
            y["compania"] = y["compania"] or c2u.get(y["codigo"], y["codigo"])
            y["nombre_compania"] = CO.get(y["compania"], "")
            y["gestion"] = (G.get((y["compania"], "mov", str(y["id"]))) or [None])[-1]
            dom.recl_info(y)
            y["contra"] = {"id": x["id"], "doc": f"{x['tipo_documento'] or ''} {x['documento'] or ''}".strip(), "batch": x["batch"], "fecha": x["fecha"], "area": x["area"] or "", "valor": x["ingreso"], "por": por, "visible": True}
            extra.append(y)
            idP.add(y["id"])
    if n_val:
        al.append({"tipo": "warn", "titulo": f"{n_val} no facturado(s) con su reverso también no facturado", "txt": "Ingreso y anulación del mismo tercero y cuenta que no se compensaron.", "ruta": "di-dash"})

    if compania:
        M_all = [x for x in M_all if x["compania"] == U_]
    llave = lambda x: (x["compania"], x.get("factura") or "", x.get("etapa") or "")
    KAN = {llave(x) for x in M if x["estado"] == "Facturado" and x.get("etapa") in dom.ANULES}
    anul = [x for x in M_all if x["estado"] == "Facturado" and x.get("etapa") in dom.ANULES and llave(x) in KAN]
    idM = {x["id"] for x in M}
    for x in anul:
        if x["id"] not in idM:
            x["otra_area"] = True
            x["gestion"] = (G.get((x["compania"], "mov", str(x["id"]))) or [None])[-1]
            x["nombre_compania"] = CO.get(x["compania"], "")

    serie = _serie_kpi(meses, mes, area, compania, libro)
    return {
        "causales": cat.reglas()["causales"], "mes": mes, "mes_ant": ant, "serie": serie, "meses": meses,
        "areas": areas, "nombres": CO, "kpi": K, "kpi_ant": KA,
        "puc": cat.mapa_puc(), "puc_nivel": cat.niveles_puc(), "nombres_codigo": NCO,
        "libros": libros, "libro": libro, "usuarios": cat.usuarios_area(),
        "lista_companias": [{"compania": k, "nombre": CO.get(k, "")} for k in lista], "compania": U_,
        "por_cuenta": [{"cuenta": k[0], "nombre": k[1], "area": k[2], "codigo": k[3], **{a: round(b, 2) for a, b in v.items()}} for k, v in CU.items()],
        "por_concepto": sorted([{"concepto": k, **v} for k, v in PCO.items()], key=lambda x: (x["concepto"] == "", -abs(x["valor"]))),
        "por_area": sorted([{"area": k, **v} for k, v in PA.items()], key=lambda x: (x["area"] == "Sin área", -(x["no_facturado"] + abs(x["diferencia"]) + x["facturado"]))),
        "por_compania": comp, "pendientes": _con_pareja(pend, extra), "n_pendientes": len(pend),
        "facturas": sorted(FP, key=lambda x: -abs(x["diferencia"])), "alertas": al,
        "anulados_mov": sorted(anul, key=lambda x: (x.get("factura") or "", x.get("fecha") or "", -x["ingreso"])),
        "facturados_mov": sorted([{k: v for k, v in x.items() if v is not None and k != "observacion"} | {"pct": PCTF.get((x["compania"], x.get("factura") or ""), 100)} for x in M if clase(x) == "facturado"], key=lambda x: -abs(x["ingreso"])),
        "otros_mov": [x for x in M if clase(x) not in ("facturado", "no_facturado", "diferencia") and not (x["estado"] == "Facturado" and x.get("etapa") in dom.ANULES)],
        "facturadas": sorted([{**x, "pct": dom.pct_factura(x)} for x in RF if x["estado"] == "Facturado"], key=lambda x: -abs(x["valor_dian"])),
    }


def movimientos_cuenta(mes="", area="", compania="", nombre="", cuentas=None, clase="", libro="", codigo="") -> Dict[str, Any]:
    cat.iniciar()
    area = (area or "").upper()
    cuentas = [str(x) for x in (cuentas or []) if str(x)]
    c2u, CO, _cods = cat.unidades()
    G = gest.gest_map()
    q = """SELECT x.id, m.compania AS compania, x.compania AS codigo, x.fecha, x.an8, x.descripcion_an8, x.tipo_documento,
              x.documento, x.batch, x.cuenta_contable, x.descripcion_cuenta, x.descripcion_batch,
              COALESCE(k.usuario, x.usuario) AS usuario, k.usuario AS usuario_manual, x.libro,
              (ABS(COALESCE(x.credito,0))-ABS(COALESCE(x.debito,0))) AS ingreso,
              COALESCE(m.estado,'') AS estado, m.factura, m.etapa, m.area, m.observacion
           FROM di_aux x LEFT JOIN di_res_mov m ON m.aux_id=x.id LEFT JOIN di_usu_manual k ON k.aux_id=x.id WHERE 1=1"""
    a: List[Any] = []
    if mes and mes != "*":
        q += " AND x.mes=?"
        a.append(mes)
    if libro:
        q += " AND COALESCE(x.libro,'')=?"
        a.append(libro)
    if codigo:
        q += " AND x.compania=?"
        a.append(str(codigo))
    ar_ = ("" if area == "SIN ÁREA" else area) if area else None
    if nombre:
        q += " AND (TRIM(COALESCE(x.descripcion_cuenta,''))=?" + (f" OR (TRIM(COALESCE(x.descripcion_cuenta,''))='' AND x.cuenta_contable IN ({','.join('?' * len(cuentas))}))" if cuentas else "") + ")"
        a += [nombre] + cuentas
    elif cuentas:
        q += f" AND x.cuenta_contable IN ({','.join('?' * len(cuentas))})"
        a += cuentas
    L = LH.query_dicts(q, a, tablas=["di_aux", "di_res_mov"], small_tables=cat.small_tables_for_duckdb())
    u = cat.uni(compania) if compania else ""
    out, an = [], []
    for x in L:
        x["compania"] = x["compania"] or c2u.get(x["codigo"], x["codigo"])
        if u and x["compania"] != u:
            continue
        dom.recl_info(x)
        e = x["estado"]
        k = (
            "anulado" if (e == "Facturado" and x["etapa"] in dom.ANULES) or (e == "No facturado" and x["etapa"])
            else "facturado" if e == "Facturado"
            else "no_facturado" if e == "No facturado"
            else "diferencia" if e == "Pendiente de análisis"
            else "sin_conciliar"
        )
        x["clase"] = k
        x["nombre_compania"] = CO.get(x["compania"], "")
        x["gestion"] = (G.get((x["compania"], "mov", str(x["id"]))) or [None])[-1]
        if (clase == "f" and k != "facturado") or (clase == "n" and k != "no_facturado") or (clase == "o" and k not in ("diferencia", "sin_conciliar")) or (clase == "a" and k != "anulado"):
            continue
        if ar_ is not None and (x["area"] or "").upper() != ar_:
            if k == "anulado" and e == "Facturado":
                an.append(x)
            continue
        out.append(x)
    ll = lambda x: (x["compania"], x.get("factura") or "", x.get("etapa") or "")
    KA_ = {ll(x) for x in out if x["clase"] == "anulado"}
    an = [x for x in an if ll(x) in KA_]
    for x in an:
        x["otra_area"] = True
    out.sort(key=lambda x: -abs(x["ingreso"]))
    an.sort(key=lambda x: (x.get("factura") or "", x.get("fecha") or "", -x["ingreso"]))
    return {"filas": (out + an)[:20000], "n": len(out), "n_anul": sum(1 for x in out if x["clase"] == "anulado"), "n_contra": len(an), "total": round(sum(x["ingreso"] for x in out), 2)}


def reporte(tipo: str, mes: str = "", compania: str = "", area: str = "") -> Dict[str, Any]:
    cat.iniciar()
    compania = cat.uni(compania) if compania else ""
    CO = cat.unidades()[1]
    meses = sorted({str(r[0]) for r in LH.query_tuples("SELECT DISTINCT mes FROM di_res_fact WHERE mes<>'' UNION SELECT DISTINCT mes FROM di_aux", tablas=["di_res_fact", "di_aux"]) if r[0]}, reverse=True)
    areas = sorted({u["area"] for u in cat.usuarios()["usuarios"] if u["area"]})
    cias = sorted({str(r[0]) for r in LH.query_tuples("SELECT DISTINCT compania FROM di_res_fact", tablas=["di_res_fact"]) if r[0]})
    base = {"causales": cat.reglas()["causales"], "meses": meses, "areas": areas, "nombres": CO, "companias": cias}
    if tipo == "prov":
        V = crg.validar_proveedor()
        L = [x for x in V["diferencias"] if (not mes or (x["fecha"] or "")[:7] == mes) and (not compania or x["compania"] == compania)]
        return {**base, "filas": L, "conteo": V["conteo"]}
    RF, NF = _rf_nf(mes=mes or None, compania=compania, area=area)
    G = gest.gest_map()
    for x in RF:
        x["nombre_compania"] = CO.get(x["compania"], "")
        x["gestion"] = (G.get((x["compania"], "factura", x["factura"])) or [None])[-1]
    for x in NF:
        x["nombre_compania"] = CO.get(x["compania"], "")
        x["gestion"] = (G.get((x["compania"], "mov", str(x["id"]))) or [None])[-1]
    if tipo == "facturas":
        return {**base, "filas": sorted([x for x in RF if x["estado"] in dom.PEND or x["estado"] == "No facturado"], key=lambda x: -abs(x["diferencia"]))}
    if tipo == "sin":
        return {**base, "filas": sorted(NF, key=lambda x: -x["ingreso"])}
    if tipo == "resumen":
        G2 = defaultdict(lambda: ([], []))
        for x in RF:
            G2[(x["compania"], x["mes"] or "")][0].append(x)
        for x in NF:
            G2[(x["compania"], (x["fecha"] or "")[:7])][1].append(x)
        return {**base, "filas": sorted([{"compania": k[0], "nombre_compania": CO.get(k[0], ""), "mes": k[1], **_resumen(*v)} for k, v in G2.items()], key=lambda x: (x["mes"], x["compania"]), reverse=True)}
    raise ValueError("Reporte no válido")


def conciliaciones(mes: str = "") -> Dict[str, Any]:
    cat.iniciar()
    meses = sorted({str(r[0]) for r in LH.query_tuples("SELECT DISTINCT substr(fecha,1,7) FROM di_dian UNION SELECT DISTINCT mes FROM di_aux", tablas=["di_dian", "di_aux"]) if r[0]}, reverse=True)
    todos = mes == "*"
    mes = "*" if todos else (mes if mes in meses else (meses[0] if meses else ""))
    P = () if todos else (mes,)
    wD = "1=1" if todos else "substr(d.fecha,1,7)=?"
    wX = "1=1" if todos else "x.mes=?"
    wF = "1=1" if todos else "mes=?"
    c2u, NOM, CODS = cat.unidades()

    D = {r[0]: (int(r[1]), float(r[2] or 0)) for r in LH.query_tuples(f"SELECT compania, COUNT(*), SUM(valor*{dom.SQL_SIGNO}) FROM di_dian d WHERE {wD} GROUP BY compania", P, tablas=["di_dian"])}
    A = defaultdict(lambda: [0, 0.0])
    for r in LH.query_tuples(f"SELECT compania, COUNT(*), SUM(ABS(COALESCE(credito,0))-ABS(COALESCE(debito,0))) FROM di_aux x WHERE {wX} GROUP BY compania", P, tablas=["di_aux"]):
        a = A[c2u.get(r[0], r[0])]
        a[0] += int(r[1])
        a[1] += float(r[2] or 0)
    FC = {r[0]: int(r[1]) for r in LH.query_tuples(f"SELECT compania, COUNT(*) FROM di_res_fact WHERE {wF} AND estado='Facturado' GROUP BY compania", P, tablas=["di_res_fact"])}
    MC = {r[0]: int(r[1]) for r in LH.query_tuples(f"SELECT m.compania, COUNT(*) FROM di_aux x JOIN di_res_mov m ON m.aux_id=x.id WHERE {wX} AND m.estado='Facturado' GROUP BY m.compania", P, tablas=["di_aux", "di_res_mov"])}
    PF = {r[0]: (int(r[1]), float(r[2] or 0)) for r in LH.query_tuples(f"SELECT compania, COUNT(*), SUM(ABS(diferencia)) FROM di_res_fact WHERE {wF} AND estado IN ('Pendiente de análisis', ?) GROUP BY compania", list(P) + [dom.SIN_LIBROS], tablas=["di_res_fact"])}
    SF = {r[0]: (int(r[1]), float(r[2] or 0)) for r in LH.query_tuples(f"SELECT m.compania, COUNT(*), SUM(ABS(COALESCE(x.credito,0))-ABS(COALESCE(x.debito,0))) FROM di_aux x JOIN di_res_mov m ON m.aux_id=x.id WHERE {wX} AND m.estado='No facturado' AND COALESCE(m.etapa,'')='' GROUP BY m.compania", P, tablas=["di_aux", "di_res_mov"])}
    PD = {r[0]: (int(r[1]), float(r[2] or 0)) for r in LH.query_tuples(f"SELECT d.compania, COUNT(*), SUM(d.valor*{dom.SQL_SIGNO.replace('tipo_doc', 'd.tipo_doc')}) FROM di_dian d LEFT JOIN di_res_fact r ON r.compania=d.compania AND r.factura=d.factura WHERE {wD} AND NOT (COALESCE(r.estado,'')='Facturado' OR (COALESCE(r.estado,'')='No facturado' AND COALESCE(r.n_mov,0)>0)) GROUP BY d.compania", P, tablas=["di_dian", "di_res_fact"])}
    TD = {r[0] for r in LH.query_tuples("SELECT DISTINCT compania FROM di_dian", tablas=["di_dian"]) if r[0]}
    TE = {c2u.get(r[0], r[0]) for r in LH.query_tuples("SELECT DISTINCT compania FROM di_erp", tablas=["di_erp"]) if r[0]}
    TA = {c2u.get(r[0], r[0]) for r in LH.query_tuples("SELECT DISTINCT compania FROM di_aux", tablas=["di_aux"]) if r[0]}
    RU = cat.listar_runs()
    ult = _ult_por_unidad(c2u)

    L = []
    for k in sorted(TD | TA):
        dn, dv = D.get(k, (0, 0.0))
        an, av = A.get(k, (0, 0.0))
        ru = RU.get(k)
        fc, mc = FC.get(k, 0), MC.get(k, 0)
        pf, sf, pd_ = PF.get(k, (0, 0.0)), SF.get(k, (0, 0.0)), PD.get(k, (0, 0.0))
        tot = dn + an
        dif = round(pd_[1], 2)
        est = "Sin datos" if not tot else "Sin ejecutar" if not ru else "Desactualizada" if ult.get(k) and ult[k] > ru["ejecutado_en"] else "Conciliada" if abs(dif) < 1 else "Con pendientes"
        L.append({
            "compania": k, "nombre": NOM.get(k, ""), "nit": k if len(k) > 5 else "", "codigos": CODS.get(k, []),
            "facturas": dn, "valor_dian": dv, "movimientos": an, "libros": av,
            "no_facturado": round(sf[1], 2), "n_no_facturado": sf[0], "diferencia": dif, "pend_dian": pd_[0],
            "dif_total": round(dv - av, 2), "conc_facturas": fc, "conc_mov": mc,
            "avance": round((fc + mc) / tot * 100) if tot else 0, "pendientes": pf[0], "valor_pend": pf[1],
            "sin_factura": sf[0], "valor_sin": sf[1], "estado": est,
            "falta": [x for x, ok in (("Informe DIAN", k in TD), ("Facturas ERP", k in TE), ("Auxiliar", k in TA)) if not ok],
            "ultima": (ru or {}).get("ejecutado_en"), "por": (ru or {}).get("usuario"),
            "resumen": json.loads((ru or {}).get("resumen") or "{}"),
        })
    return {"mes": mes, "meses": meses, "conciliaciones": L, "reglas": cat.reglas()}


def detalle_compania(comp: str, mes: str = "") -> Dict[str, Any]:
    cat.iniciar()
    comp = cat.uni(comp)
    _c2u, NOM, CODS = cat.unidades()
    cods = CODS.get(comp) or [comp]
    ph = ",".join("?" * len(cods))
    small = cat.small_tables_for_duckdb()

    q, a = "SELECT * FROM di_res_fact WHERE compania=?", [comp]
    if mes:
        q += " AND (mes=? OR mes='')"
        a.append(mes)
    F = [dom.firmar(r) for r in LH.query_dicts(q + " ORDER BY fecha, factura", a, tablas=["di_res_fact"], particiones_por_tabla={"di_res_fact": [comp]})]
    vistas = {x["factura"] for x in F}

    qd, ad = "SELECT * FROM di_dian WHERE compania=?", [comp]
    if mes:
        qd += " AND substr(fecha,1,7)=?"
        ad.append(mes)
    D_rows = LH.query_dicts(qd + " ORDER BY fecha, factura", ad, tablas=["di_dian"], particiones_por_tabla={"di_dian": [comp]})
    for d in D_rows:
        if d["factura"] in vistas:
            continue
        F.append(dom.firmar({
            "compania": comp, "factura": d["factura"], "fecha": d["fecha"], "mes": (d["fecha"] or "")[:7],
            "nit": d["nit"], "receptor": d["receptor"], "tipo_doc": d["tipo_doc"],
            "valor_dian": float(d["valor"] or 0), "esperado": float(d["valor"] or 0), "libros": 0.0,
            "diferencia": float(d["valor"] or 0), "estado": "", "etapa": "",
            "observacion": "Publicada después de la última ejecución del Conciliador", "n_mov": 0, "usuario": "", "area": "", "proveedor": "",
        }))

    q2 = (
        """SELECT x.id, x.compania AS codigo, x.fecha, x.an8, x.descripcion_an8, x.tipo_documento, x.documento, x.batch,
              x.cuenta_contable, x.proyecto, x.usuario, x.descripcion_batch, x.libro,
              (ABS(COALESCE(x.credito,0))-ABS(COALESCE(x.debito,0))) AS ingreso,
              m.factura, m.estado, m.etapa, m.observacion, m.area,
              (SELECT 1 FROM di_manual k WHERE k.aux_id=x.id LIMIT 1) AS manual
           FROM di_aux x LEFT JOIN di_res_mov m ON m.aux_id=x.id WHERE x.compania IN (""" + ph + ")"
    )
    a2: List[Any] = list(cods)
    if mes:
        q2 += " AND x.mes=?"
        a2.append(mes)
    M = LH.query_dicts(
        q2 + " ORDER BY x.fecha, x.batch, x.id",
        a2,
        tablas=["di_aux", "di_res_mov"],
        particiones_por_tabla={"di_res_mov": [res_mov_bucket(comp)]},
        small_tables=small,
    )
    for x in M:
        x["nit"] = dom.nit_de_texto(x["descripcion_an8"])
        x["nombre"] = dom.nombre_de_texto(x["descripcion_an8"])
        dom.recl_info(x)

    vistas = {x["factura"] for x in F}
    candidatas_raw = {str(x["factura"]) for x in M if x.get("factura")} - vistas
    if candidatas_raw:
        if not mes:
            dian_all = {str(d["factura"]) for d in D_rows}
        else:
            dian_all = {
                str(r[0])
                for r in LH.query_tuples(
                    "SELECT DISTINCT factura FROM di_dian WHERE compania=?",
                    [comp],
                    tablas=["di_dian"],
                    particiones_por_tabla={"di_dian": [comp]},
                )
                if r[0]
            }
        candidatas = sorted(candidatas_raw - dian_all)
        if candidatas:
            prov_by_f: Dict[str, Dict[str, Any]] = {}
            if len(candidatas) <= 500:
                ph_f = ",".join("?" * len(candidatas))
                prov_rows = LH.query_dicts(
                    f"SELECT factura, nit, nombre, tipo_doc FROM di_prov WHERE factura IN ({ph_f})",
                    candidatas,
                    tablas=["di_prov"],
                )
            else:
                cand_set = set(candidatas)
                prov_rows = [
                    r
                    for r in LH.query_dicts(
                        "SELECT factura, nit, nombre, tipo_doc FROM di_prov",
                        tablas=["di_prov"],
                    )
                    if str(r.get("factura") or "") in cand_set
                ]
            for pr in prov_rows:
                fk = str(pr.get("factura") or "")
                if fk and fk not in prov_by_f:
                    prov_by_f[fk] = pr
            for fa_ in candidatas:
                nt = prov_by_f.get(fa_)
                if not nt:
                    continue
                F.append(dom.firmar({
                    "compania": comp, "factura": fa_, "fecha": "", "mes": "", "nit": nt.get("nit") or "",
                    "receptor": nt.get("nombre") or "", "tipo_doc": nt.get("tipo_doc") or "",
                    "valor_dian": 0.0, "esperado": 0.0, "libros": 0.0, "diferencia": 0.0,
                    "estado": "Pendiente de análisis", "etapa": "",
                    "observacion": "No transmitida: está solo en el Informe Proveedor; crúcela a mano con su creación y su reverso en libros",
                    "n_mov": 0, "usuario": "", "area": "", "proveedor": "Solo en proveedor",
                }))

    meses = sorted({
        str(r[0]) for r in LH.query_tuples(
            f"SELECT DISTINCT mes FROM di_aux WHERE compania IN ({ph}) UNION SELECT DISTINCT mes FROM di_res_fact WHERE compania=? AND mes<>''",
            list(cods) + [comp],
            tablas=["di_aux", "di_res_fact"],
            particiones_por_tabla={"di_res_fact": [comp]},
        ) if r[0]
    }, reverse=True)
    cias_cfg = {c["compania"]: c for c in cat.companias()["companias"]}
    factors = [float(cias_cfg[c]["factor"]) for c in cods if c in cias_cfg and cias_cfg[c].get("factor")]
    factor_min = min(factors) if factors else 1.0
    run = cat.listar_runs().get(comp)
    G = gest.gest_map(comp)
    for x in F:
        x["gestion"] = G.get((comp, "factura", x["factura"]), [])
    for x in M:
        x["gestion"] = G.get((comp, "mov", str(x["id"])), [])

    n_dian = (
        len(D_rows)
        if not mes
        else int(LH.query_tuples("SELECT COUNT(*) FROM di_dian WHERE compania=?", [comp], tablas=["di_dian"], particiones_por_tabla={"di_dian": [comp]})[0][0] or 0)
    )
    n_erp = int(LH.query_tuples(f"SELECT COUNT(*) FROM di_erp WHERE compania IN ({ph})", cods, tablas=["di_erp"])[0][0] or 0)
    por_pub = [
        {"id": str(r.get("ROWID") or ""), "tipo": str(r.get("tipo") or ""), "archivo": str(r.get("archivo") or "")}
        for r in cc.zcql_fetch_all("di_cargas", "ROWID, tipo, archivo", where="estado='Por publicar'")
    ]
    return {
        "diag": {"dian": n_dian, "erp": n_erp, "por_publicar": por_pub, "nit": comp if len(comp) > 5 else ""},
        "compania": comp, "nombre": NOM.get(comp, ""),
        "codigos": [{"codigo": k, "nombre": (cias_cfg.get(k) or {}).get("nombre", "")} for k in cods],
        "factor": factor_min, "mes": mes, "meses": meses, "facturas": F, "movimientos": M,
        "ejecutado": run, "tolerancia": cat.reglas()["tolerancia"], "causales": cat.reglas()["causales"],
    }


def gestion_nf(mes: str = "*", compania: str = "", area: str = "") -> Dict[str, Any]:
    cat.iniciar()
    c2u, CO, _cods = cat.unidades()
    meses = sorted({str(r[0]) for r in LH.query_tuples("SELECT DISTINCT mes FROM di_aux", tablas=["di_aux"]) if r[0]}, reverse=True)
    mes = mes if mes == "*" or mes in meses else "*"
    q = (
        """SELECT x.id, m.compania AS compania, x.compania AS codigo, x.libro, x.fecha, x.mes, x.an8, x.descripcion_an8,
              x.tipo_documento, x.documento, x.batch, x.cuenta_contable, x.descripcion_cuenta, x.descripcion_batch,
              COALESCE(k.usuario, x.usuario) AS usuario, UPPER(COALESCE(m.area,'')) AS area,
              (ABS(COALESCE(x.credito,0))-ABS(COALESCE(x.debito,0))) AS ingreso, COALESCE(m.observacion,'') AS obs_conc
           FROM di_res_mov m JOIN di_aux x ON x.id=m.aux_id LEFT JOIN di_usu_manual k ON k.aux_id=x.id
           WHERE m.estado='No facturado' AND COALESCE(m.etapa,'')=''"""
        + ("" if mes == "*" else " AND x.mes=?")
    )
    L = [
        r for r in LH.query_dicts(q, () if mes == "*" else [mes], tablas=["di_res_mov", "di_aux"], small_tables=cat.small_tables_for_duckdb())
        if not str(r["obs_conc"]).startswith(dom.ANULES)
    ]
    G = gest.gest_map()
    CN = [c["concepto"] for c in cat.conceptos()["conceptos"]]
    for x in L:
        x["compania"] = x["compania"] or c2u.get(x["codigo"], x["codigo"])
        x["nombre_compania"] = CO.get(x["compania"], "")
        g = (G.get((x["compania"], "mov", str(x["id"]))) or [None])[-1] or {}
        x["concepto"] = g.get("concepto") or ""
        x["observacion"] = (g.get("texto") or "") if (g.get("texto") or "") not in (x["concepto"], g.get("causal") or "") else ""
        x["causal"] = g.get("causal") or ""
        x["gest_usuario"] = g.get("usuario") or ""
        x["gest_fecha"] = g.get("creado_en") or ""
    cias = sorted({x["compania"] for x in L}, key=lambda k: CO.get(k) or k)
    areas = sorted({x["area"] or "SIN ÁREA" for x in L})
    if compania:
        u = cat.uni(compania)
        L = [x for x in L if x["compania"] == u]
    if area:
        a_ = area.upper()
        L = [x for x in L if (x["area"] or "SIN ÁREA") == a_]
    L.sort(key=lambda x: (-abs(x["ingreso"] or 0), x["id"]))
    return {"mes": mes, "meses": meses, "companias": [{"compania": k, "nombre": CO.get(k, "")} for k in cias], "areas": areas, "conceptos": CN, "filas": L}


def balance_prueba(
    fecha_desde="", fecha_hasta="", nivel_desde="Clase", nivel_hasta="Tercero",
    cuenta_desde="", cuenta_hasta="", libro="", codigo="",
) -> Dict[str, Any]:
    cat.iniciar()
    fd = (dom.fs(fecha_desde) or "") if fecha_desde else ""
    fh = (dom.fs(fecha_hasta) or "") if fecha_hasta else ""
    if fd and fh and fd > fh:
        raise ValueError("La fecha desde es mayor que la fecha hasta")
    i0 = dom.NIVELES_BAL.index(nivel_desde) if nivel_desde in dom.NIVELES_BAL else 0
    i1 = dom.NIVELES_BAL.index(nivel_hasta) if nivel_hasta in dom.NIVELES_BAL else len(dom.NIVELES_BAL) - 1
    if i0 > i1:
        raise ValueError("El nivel desde debe ser mayor o igual que el nivel hasta (de Clase hacia Tercero)")
    cd, ch = dom.dig(cuenta_desde), dom.dig(cuenta_hasta)

    q = """SELECT id, compania, COALESCE(libro,'') AS libro, cuenta_contable, COALESCE(descripcion_cuenta,'') AS dc,
              COALESCE(an8,'') AS an8, COALESCE(descripcion_an8,'') AS da, fecha, mes,
              COALESCE(inicial,0) AS ini, ABS(COALESCE(debito,0)) AS deb, ABS(COALESCE(credito,0)) AS cre
           FROM di_aux WHERE 1=1"""
    a: List[Any] = []
    if codigo:
        q += " AND compania=?"
        a.append(dom.cia(codigo))
    if libro:
        q += " AND COALESCE(libro,'')=?"
        a.append(libro)
    L = LH.query_dicts(q + " ORDER BY fecha, id", a, tablas=["di_aux"])
    libros = sorted({str(r[0]) for r in LH.query_tuples("SELECT DISTINCT libro FROM di_aux WHERE COALESCE(libro,'')<>''", tablas=["di_aux"]) if r[0]})
    cods = sorted({str(r[0]) for r in LH.query_tuples("SELECT DISTINCT compania FROM di_aux", tablas=["di_aux"]) if r[0]})
    NCO = {c["compania"]: c["nombre"] for c in cat.companias()["companias"]}
    rng = LH.query_tuples("SELECT MIN(fecha), MAX(fecha) FROM di_aux", tablas=["di_aux"])[0]

    PU, PN = cat.mapa_puc(), cat.niveles_puc()
    PK = {nv: sorted([k for k, v in PN.items() if v == nv], key=len, reverse=True) for nv in dom.NDG_BAL}

    def fpu(k):
        if not k.startswith("8"):
            return k
        cl = max([z for z in PK["Clase"] if z != k and k.startswith(z)], key=len, default="")
        return cl + "." + k[len(cl):] if cl else k

    def ancestros(cta):
        d = dom.dig(cta)
        out = []
        for nv in ("Clase", "Grupo", "Cuenta", "Subcuenta"):
            m = next((k for k in PK[nv] if d.startswith(k) and len(k) < len(d)), "")
            if not m and not str(cta).strip().startswith("8") and len(d) > dom.NDG_BAL[nv]:
                m = d[:dom.NDG_BAL[nv]]
            out.append(m)
        return out

    G = defaultdict(lambda: {"ini": {}, "rows": [], "dc": "", "da": ""})
    for r in L:
        d = dom.dig(r["cuenta_contable"])
        if not d or not dom.en_rango_cta(d, cd, ch):
            continue
        g = G[(r["libro"], r["cuenta_contable"], r["an8"])]
        g["rows"].append(r)
        if r["dc"]:
            g["dc"] = r["dc"]
        if r["da"]:
            g["da"] = r["da"]
        if r["mes"] and abs(r["ini"]) > 0.005 and r["mes"] not in g["ini"]:
            g["ini"][r["mes"]] = r["ini"]

    mD = fd[:7]
    N: Dict[Any, Dict[str, Any]] = {}
    tot = {"anterior": 0.0, "debito": 0.0, "credito": 0.0}
    for (lb, cta, a8), g in G.items():
        meses = sorted({r["mes"] for r in g["rows"] if r["mes"]})
        if not meses:
            continue
        if fd:
            m0 = next((m for m in meses if m >= mD), None)
            if m0:
                ant = g["ini"].get(m0, 0.0) + sum(r["deb"] - r["cre"] for r in g["rows"] if r["mes"] == m0 and (r["fecha"] or "") < fd)
            else:
                mL = meses[-1]
                ant = g["ini"].get(mL, 0.0) + sum(r["deb"] - r["cre"] for r in g["rows"] if r["mes"] == mL)
        else:
            ant = g["ini"].get(meses[0], 0.0)
        en = [r for r in g["rows"] if (not fd or (r["fecha"] or "") >= fd) and (not fh or (r["fecha"] or "") <= fh)]
        deb, cre = sum(r["deb"] for r in en), sum(r["cre"] for r in en)
        if abs(ant) < 0.005 and abs(deb) < 0.005 and abs(cre) < 0.005:
            continue
        tot["anterior"] += ant
        tot["debito"] += deb
        tot["credito"] += cre
        anc = ancestros(cta)
        d = dom.dig(cta)
        path = [lb] + anc + [d, a8]
        for i, nv in enumerate(dom.NIVELES_BAL):
            k = path[i + 1]
            if not k and nv != "Tercero":
                continue
            if nv == "Tercero" and not a8:
                continue
            key = tuple(path[:i + 2])
            n = N.get(key)
            if not n:
                if nv == "Auxiliar":
                    cod, des, ter = str(cta).strip(), g["dc"] or PU.get(d, ""), ""
                elif nv == "Tercero":
                    cod, des, ter = str(cta).strip(), g["da"], a8
                else:
                    cod, des, ter = fpu(k), PU.get(k, ""), ""
                n = N[key] = {"libro": lb, "nivel": nv, "cuenta": cod, "tercero": ter, "descripcion": des, "anterior": 0.0, "debito": 0.0, "credito": 0.0, "_k": key}
            n["anterior"] += ant
            n["debito"] += deb
            n["credito"] += cre

    filas = []
    for key in sorted(N):
        n = N[key]
        if not (i0 <= dom.NIVELES_BAL.index(n["nivel"]) <= i1):
            continue
        n = {k: v for k, v in n.items() if k != "_k"}
        for k in ("anterior", "debito", "credito"):
            n[k] = round(n[k], 2)
        n["final"] = round(n["anterior"] + n["debito"] - n["credito"], 2)
        filas.append(n)
    tot = {k: round(v, 2) for k, v in tot.items()}
    tot["final"] = round(tot["anterior"] + tot["debito"] - tot["credito"], 2)
    return {
        "filas": filas, "total": tot, "niveles": dom.NIVELES_BAL, "libros": libros,
        "codigos": [{"codigo": k, "nombre": NCO.get(k, "")} for k in cods],
        "fecha_min": rng[0] or "", "fecha_max": rng[1] or "",
        "filtros": {
            "fecha_desde": fd, "fecha_hasta": fh, "nivel_desde": dom.NIVELES_BAL[i0], "nivel_hasta": dom.NIVELES_BAL[i1],
            "cuenta_desde": cuenta_desde or "", "cuenta_hasta": cuenta_hasta or "", "libro": libro or "",
            "codigo": codigo or "", "nombre_codigo": NCO.get(dom.cia(codigo), "") if codigo else "",
        },
    }


def conciliacion_fe(unidad="", fecha_desde="", fecha_hasta="", libro="") -> Dict[str, Any]:
    cat.iniciar()
    fd = (dom.fs(fecha_desde) or "") if fecha_desde else ""
    fh = (dom.fs(fecha_hasta) or "") if fecha_hasta else ""
    if fd and fh and fd > fh:
        raise ValueError("La fecha desde es mayor que la fecha hasta")
    c2u, NOM, CODS = cat.unidades()
    unidades = sorted({c2u.get(str(r[0]), str(r[0])) for r in LH.query_tuples("SELECT DISTINCT compania FROM di_aux", tablas=["di_aux"]) if r[0]})
    u = cat.uni(unidad) if unidad else ""
    cods = (CODS.get(u) or [u]) if u else []

    q = """SELECT x.id, x.compania, COALESCE(x.libro,'') AS libro, x.cuenta_contable, COALESCE(x.descripcion_cuenta,'') AS dc,
              COALESCE(x.an8,'') AS an8, x.fecha, x.mes, COALESCE(x.inicial,0) AS ini,
              ABS(COALESCE(x.debito,0)) AS deb, ABS(COALESCE(x.credito,0)) AS cre,
              COALESCE(m.estado,'') AS estado, COALESCE(m.etapa,'') AS etapa
           FROM di_aux x LEFT JOIN di_res_mov m ON m.aux_id=x.id WHERE 1=1"""
    a: List[Any] = []
    if cods:
        q += f" AND x.compania IN ({','.join('?' * len(cods))})"
        a += list(cods)
    if libro:
        q += " AND COALESCE(x.libro,'')=?"
        a.append(libro)
    L = LH.query_dicts(q + " ORDER BY x.fecha, x.id", a, tablas=["di_aux", "di_res_mov"])
    R = cat.fiscal()["fiscal"]
    cias_cfg = cat.companias()["companias"]
    NCO = {c["compania"]: c["nombre"] for c in cias_cfg}
    NIT = {c["compania"]: c["nit"] for c in cias_cfg}
    periodo = f"{fd}|{fh}"
    AJ = {
        (str(r.get("compania") or ""), str(r.get("cuenta") or "")): {
            "aumento": float(r.get("aumento") or 0),
            "ajuste": float(r.get("ajuste") or 0),
            "observacion": str(r.get("observacion") or ""),
        }
        for r in cc.zcql_fetch_all("di_fiscal_aj", "*", where=f"unidad={cc.zcql_escape(u or '*')} AND periodo={cc.zcql_escape(periodo)}")
    }
    RF = LH.query_dicts(
        "SELECT * FROM di_res_fact WHERE estado=?" + (" AND compania=?" if u else ""),
        [dom.SIN_LIBROS] + ([u] if u else []),
        tablas=["di_res_fact"],
    )
    libros = sorted({str(r[0]) for r in LH.query_tuples("SELECT DISTINCT libro FROM di_aux WHERE COALESCE(libro,'')<>''", tablas=["di_aux"]) if r[0]})
    rng = LH.query_tuples("SELECT MIN(fecha), MAX(fecha) FROM di_aux", tablas=["di_aux"])[0]

    S = dom.saldos_aux(L, fd, fh)
    F = defaultdict(float)
    for r in L:
        if r["estado"] == "Facturado" and r["etapa"] not in dom.ANULES and (not fd or (r["fecha"] or "") >= fd) and (not fh or (r["fecha"] or "") <= fh):
            F[(r["compania"], r["cuenta_contable"])] += r["deb"] - r["cre"]
    B, DC = defaultdict(lambda: [0.0, 0.0, 0.0]), {}
    for (co, _lb, cta, _a8), (ant, deb, cre) in S.items():
        b = B[(co, cta)]
        b[0] += ant
        b[1] += deb
        b[2] += cre
    for r in L:
        if r["dc"]:
            DC[r["cuenta_contable"]] = r["dc"]

    filas = []
    for (co, cta) in sorted(set(B) | set(F), key=lambda k: (k[0], dom.dig(k[1]), k[1])):
        ant, deb, cre = B.get((co, cta), [0.0, 0.0, 0.0])
        sc = ant + deb - cre
        fac = F.get((co, cta), 0.0)
        aj = AJ.get((co, cta)) or {}
        if abs(sc) < 0.005 and abs(fac) < 0.005 and not aj:
            continue
        rg = dom.regla_fiscal(R, co, cta) or {}
        dep = bool(rg) and bool(rg.get("depurar", 1))
        dis = round(sc * (rg.get("pct_ajuste") or 0) / 100, 2) if dep else 0.0
        aum = aj.get("aumento") or 0.0
        neto = aum - dis
        fis = sc + neto
        if dep:
            nf = fis if rg.get("no_facturable") == "todo" else (fis - fac) if rg.get("no_facturable") == "no_facturado" else 0.0
        else:
            nf = fis - fac
        adj = aj.get("ajuste") or 0.0
        sus = fis - nf + adj
        d = dom.dig(cta)
        filas.append({
            "compania": co, "nombre_compania": NCO.get(co, ""), "grupo": "28" if d.startswith("28") else d[:1],
            "ni": 7, "tip": "", "cuenta": cta, "tercero": "", "descripcion": DC.get(cta, ""), "productivo": "",
            "anterior": round(ant, 2), "debito": round(deb, 2), "credito": round(cre, 2), "saldo": round(sc, 2),
            "disminucion": dis, "aumento": round(aum, 2), "neto": round(neto, 2), "fiscal": round(fis, 2),
            "no_facturable": round(nf, 2), "ajuste": round(adj, 2), "susceptible": round(sus, 2),
            "facturado": round(fac, 2), "diferencia": round(fac - sus, 2), "observacion": aj.get("observacion") or "",
            "regla": rg.get("descripcion") or "", "pct_ajuste": (rg.get("pct_ajuste") or 0) if dep else 0, "depura": dep,
            "trat_nf": dom.NOFACT_TXT.get(rg.get("no_facturable") or "", "") if dep else ("Lo no facturado (depuración fiscal desmarcada)" if rg else "Lo no facturado (cuenta sin tratamiento fiscal)"),
        })
    for x in RF:
        if (fd and (x["fecha"] or "") < fd) or (fh and (x["fecha"] or "") > fh):
            continue
        v = -(x["valor_dian"] or 0) * (-1 if dom.es_nota_credito(x["tipo_doc"]) else 1)
        filas.append({
            "compania": "", "nombre_compania": "", "grupo": "", "ni": "", "tip": "", "cuenta": "",
            "tercero": x["nit"] or "", "descripcion": x["factura"], "productivo": "",
            "anterior": 0, "debito": 0, "credito": 0, "saldo": 0, "disminucion": 0, "aumento": 0, "neto": 0,
            "fiscal": 0, "no_facturable": 0, "ajuste": 0, "susceptible": 0, "facturado": round(v, 2),
            "diferencia": round(v, 2), "factura_dian": True, "observacion": "Factura DIAN sin ingreso en libros",
            "regla": "", "pct_ajuste": 0, "trat_nf": "",
        })
    K = ["anterior", "debito", "credito", "saldo", "disminucion", "aumento", "neto", "fiscal", "no_facturable", "ajuste", "susceptible", "facturado", "diferencia"]
    tot = {k: round(sum(x[k] for x in filas), 2) for k in K}
    return {
        "filas": filas, "total": tot,
        "unidades": [{"unidad": k, "nombre": NOM.get(k, "")} for k in unidades], "libros": libros,
        "fecha_min": rng[0] or "", "fecha_max": rng[1] or "", "unidad": u,
        "nombre": NOM.get(u, "") if u else "Todas las compañías facturadoras",
        "nit": (u if len(u) > 5 else NIT.get(cods[0], "")) if u else "",
        "periodo": periodo, "fecha_desde": fd, "fecha_hasta": fh, "libro": libro or "",
    }
