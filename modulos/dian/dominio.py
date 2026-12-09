"""Reglas puras de dominio del módulo Operación Contable › Ingresos vs DIAN (sin I/O)."""
import datetime
import re
import time
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple

from modulos.dian import lectura as _dd

_cab, _txt, num, fecha = _dd._cab, _dd._txt, _dd.num, _dd.fecha

TIPOS = {
    "dian": "Informe DIAN",
    "prov": "Informe Proveedor",
    "erp": "Informe de facturas ERP",
    "aux": "Auxiliar contable",
}
REGLAS_INI = {
    "tolerancia": 1.0,
    "cuentas": "4 8???4",
    "campo_usuario": "USUARIO_CREACION",
    "causales": (
        "Ingreso pendiente por facturar\n"
        "Factura emitida en otro periodo\n"
        "Nota crédito pendiente\n"
        "Error de registro contable\n"
        "Diferencia en valor por revisar\n"
        "Otro"
    ),
}
SIN_LIBROS = "Sin registro en libros"
PEND = ("Pendiente de análisis", SIN_LIBROS)

ETAPA_ANUL = "Anulación en libros (mismo BATCH)"
ETAPA_RECL = "Reclasificación en libros (mismo BATCH)"
ETAPA_ANUL_T = "Anulación en libros (mismo tercero y cuenta)"
ANULES = (ETAPA_ANUL, ETAPA_RECL, ETAPA_ANUL_T)
DIAS_ANUL = 31

USUARIOS_SISTEMA = {"JDE_REPORT", "JD_REPORT"}
SQL_SIGNO = "(CASE WHEN LOWER(COALESCE(tipo_doc,'')) LIKE '%nota%cr%' THEN -1 ELSE 1 END)"

NIVELES_PUC = {1: "Clase", 2: "Grupo", 4: "Cuenta", 6: "Subcuenta"}
NIVEL_TXT = {"CLASE": "Clase", "GRUPO": "Grupo", "CUENTA": "Cuenta", "SUBCUENTA": "Subcuenta", "AUXILIAR": "Auxiliar"}
NIVELES_BAL = ["Clase", "Grupo", "Cuenta", "Subcuenta", "Auxiliar", "Tercero"]
NDG_BAL = {"Clase": 1, "Grupo": 2, "Cuenta": 4, "Subcuenta": 6}

FISCAL_SUGERIDO = [
    ("421020", "Diferencia en cambio", 100, ""),
    ("425035", "Recuperaciones (deudores, provisiones, garantías)", 100, ""),
    ("426501", "Ingresos de ejercicios anteriores", 100, ""),
    ("451005", "Terrenos (medición NIIF)", 100, ""),
    ("41301099", "Costo amortizado (DB)", 0, "todo"),
    ("41309599", "Costo amortizado (DB)", 0, "todo"),
    ("41559599", "Costo amortizado (DB)", 0, "todo"),
    ("421005", "Rendimientos financieros", 0, "todo"),
    ("421095", "Otros financieros", 0, "todo"),
    ("425030", "Descuentos condicionados", 0, "todo"),
    ("425050", "Reintegro de otros costos y gastos", 0, "todo"),
    ("425505", "Utilidad venta de propiedad, planta y equipo", 0, "todo"),
    ("429581", "Ajuste al peso", 0, "todo"),
    ("430510", "Ingresos para terceros / mandato", 0, "todo"),
    ("425530", "Por incumplimiento de contrato", 0, "no_facturado"),
    ("427505", "Intereses de mora y aprovechamientos", 0, "no_facturado"),
    ("429505", "Aprovechamientos", 0, "no_facturado"),
]
NOFACT_TXT = {"": "", "todo": "Todo", "no_facturado": "Lo no facturado"}
NOTAS_FE = [
    ("1*", "Información de saldos contables-NIIF del periodo objeto a conciliar"),
    ("2*", "Ajustes para llegar a saldos fiscales (por mediciones contables o ingresos no fiscales)"),
    ("3*", "Resultado de: Ingresos contables +/- ajustes fiscales"),
    ("4*", "Identificación de los ingresos que NO son objeto de facturación"),
    ("5*", "Más/menos ajustes y reclasificaciones"),
    ("6*", "Ingresos depurados susceptibles de facturar"),
    ("7*", "Ingresos facturados electrónicamente y efectivamente transmitidos a la DIAN"),
    ("8*", "Diferencia entre los ingresos susceptibles a facturación vs facturación electrónica efectivamente transmitida a la DIAN"),
]


def ahora() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


def dig(s: Any) -> str:
    return re.sub(r"\D", "", str(s or ""))


def fs(v: Any) -> str:
    f = fecha(v)
    return f.isoformat() if f else ""


def cia(x: Any) -> str:
    d = dig(_txt(x))
    return d[-5:].zfill(5) if d else str(x or "").strip().upper()


def canon_nit(n: Any) -> str:
    n = dig(n)
    return n[:9] if len(n) == 10 else n


def nit(x: Any) -> str:
    return dig(str(_txt(x)).split("-")[0])


def factura(prefijo: Any, numero: Any) -> str:
    p = re.sub(r"[^A-Z0-9]", "", _dd._sin_tildes(_txt(prefijo)).upper())
    n = re.sub(r"[^A-Z0-9]", "", _dd._sin_tildes(_txt(numero)).upper())
    if p and n.startswith(p) and not n[len(p):].isalpha():
        n = n[len(p):]
    if n.isdigit():
        n = n.lstrip("0") or "0"
    return p + n if n else ""


def nit_de_texto(s: Any) -> str:
    m = re.search(r"(\d[\d.]{5,14})", _txt(s))
    return nit(m.group(1)) if m else ""


def nombre_de_texto(s: Any) -> str:
    t = _txt(s)
    m = re.search(r"(\d[\d.]{5,14})(\s*-\s*\d\b)?", t)
    if not m:
        return t
    r = (t[:m.start()] + " " + t[m.end():]).strip()
    r = re.sub(r"^(CC|NIT|CE|TI|PP|C\.C\.)\b\.?", "", r, flags=re.I).strip()
    return r.strip(" -–:·,").strip() or t


def cuenta_de_ingreso(cuenta: Any, patrones: List[str]) -> bool:
    d = dig(cuenta)
    return any(len(d) >= len(p) and all(q == "?" or q == d[i] for i, q in enumerate(p)) for p in patrones)


def nivel_puc(codigo: Any) -> str:
    t = str(codigo or "").strip()
    if t.startswith("8"):
        _, _, b = t.partition(".")
        b = dig(b)
        return "Clase" if not b else "Cuenta" if len(b) <= 2 else "Subcuenta" if len(b) <= 4 else "Auxiliar"
    return NIVELES_PUC.get(len(dig(codigo)), "Auxiliar")


def cod_puc(v: Any, nivel: str = "") -> str:
    t = _txt(v)
    if isinstance(v, float) and v.is_integer():
        t = str(int(v))
    if t.startswith("8") and "." in t:
        a, _, b = t.partition(".")
        n = {"CUENTA": 2, "SUBCUENTA": 4}.get(re.sub(r"[^A-Z]", "", _txt(nivel).upper()))
        if n and len(b) < n:
            t = a + "." + b.ljust(n, "0")
    return t


def nivel_txt(txt: Any, codigo: Any) -> str:
    return NIVEL_TXT.get(re.sub(r"[^A-Z]", "", _txt(txt).upper())) or nivel_puc(codigo)


def ukey(x: Any) -> str:
    t = re.sub(r"\s+", "", str(x or "").replace("\xa0", " ")).upper()
    t = t.split("\\")[-1].split("/")[-1]
    return t.split("@")[0]


def usuario_mov(r: Dict[str, Any], campo: str) -> str:
    otro = "USUARIOTRANSACCION" if campo == "USUARIOCREACION" else "USUARIOCREACION"
    a, b = _txt(r.get(campo)).upper(), _txt(r.get(otro)).upper()
    if not a or a in USUARIOS_SISTEMA:
        return b if b and b not in USUARIOS_SISTEMA else (a or b)
    return a


def ingreso_de(inicial: Any, debito: Any, credito: Any) -> float:
    return abs(float(credito or 0)) - abs(float(debito or 0))


def es_nota_credito(tipo_doc: Any) -> bool:
    return bool(re.search(r"nota.*cr", _txt(tipo_doc), re.I))


def es_libro_aa(lb: Any) -> bool:
    t = str(lb or "").strip().upper()
    return t in ("", "AA")


def regla_de(etapa: Any) -> str:
    e = str(etapa or "")
    if e == "Manual":
        return "manual"
    if e in ANULES:
        return "anul"
    if e.startswith("Coincidencia directa"):
        return "directa"
    if e.startswith("Coincidencia por BATCH"):
        return "batch"
    if e.startswith("Variable 1"):
        return "v1"
    if e.startswith("Variable 2"):
        return "tc"
    if e.startswith("Variable 3"):
        return "factor"
    if e.startswith("Variable 4"):
        return "rr"
    if e.startswith("Variable 5"):
        return "noaut"
    if e.startswith("Por NIT"):
        return "nitfecha"
    if e.startswith("Mismo cliente"):
        return "cliente"
    if e.startswith("Complemento") or e.startswith("Coincidencia por No FACTURA"):
        return "compl"
    return ""


def recl_info(x: Dict[str, Any]) -> Dict[str, Any]:
    o = x.get("observacion") or ""
    if x.get("etapa") in ANULES and not es_libro_aa(x.get("libro")):
        x["recl"] = "Reclasificación" if x["etapa"] == ETAPA_RECL else "Anulación"
        x["estado"] = "No facturado"
        x["etapa"] = ""
    elif not x.get("etapa") and o.startswith(ANULES):
        x["recl"] = "Reclasificación" if o.startswith(ETAPA_RECL) else "Anulación"
    return x


def firmar(x: Dict[str, Any]) -> Dict[str, Any]:
    s = -1 if es_nota_credito(x.get("tipo_doc")) else 1
    x["nota"] = s < 0
    if s < 0:
        x["valor_dian"] = -abs(float(x.get("valor_dian") or 0))
        x["esperado"] = -abs(float(x.get("esperado") or 0))
        if x.get("estado") != "Facturado":
            x["diferencia"] = round(x["valor_dian"] - float(x.get("libros") or 0), 2)
    return x


def rf_tuple(comp, F, d, vd, esp, aux, dif, est, etapa, obs, n, u, area, PV, tol):
    p = PV.get(F)
    pv = (
        ("Sin proveedor" if PV else "")
        if not p
        else (
            "Igual"
            if d and abs(float(p["total"]) - float(d.get("total") or 0)) <= tol
            else ("Valor distinto" if d else "Solo en proveedor")
        )
    )
    f = (d or {}).get("fecha") or ""
    return (
        comp, F, f, f[:7], (d or {}).get("nit", ""), (d or {}).get("receptor", ""),
        (d or {}).get("tipo_doc", ""), round(float(vd), 2), round(float(esp), 2),
        round(float(aux), 2), round(float(dif), 2), est, etapa, (obs or "")[:500],
        int(n), u, area, pv,
    )


def pct_factura(x: Dict[str, Any]) -> int:
    v, e = abs(float(x.get("valor_dian") or 0)), abs(float(x.get("esperado") or 0))
    return round(e / v * 100) if v > 0.005 and 0.005 < e < v - 0.005 else 100


def fin_mes(m: str) -> str:
    y, mm = int(m[:4]), int(m[5:7])
    return (datetime.date(y + (mm == 12), mm % 12 + 1, 1) - datetime.timedelta(days=1)).isoformat()


def en_rango_cta(d: str, desde: str, hasta: str) -> bool:
    if desde and d[:len(desde)] < desde:
        return False
    if hasta and d[:len(hasta)] > hasta:
        return False
    return True


def regla_fiscal(R: List[Dict[str, Any]], codigo: str, cuenta: str) -> Optional[Dict[str, Any]]:
    d = dig(cuenta)
    mejor = None
    for r in R:
        if not d.startswith(r["prefijo"]) or (r["compania"] and r["compania"] != codigo):
            continue
        k = (1 if r["compania"] else 0, len(r["prefijo"]))
        if mejor is None or k > mejor[0]:
            mejor = (k, r)
    return mejor[1] if mejor else None


def saldos_aux(L: List[Dict[str, Any]], fd: str, fh: str) -> Dict[Tuple[str, str, str, str], Tuple[float, float, float]]:
    G = defaultdict(lambda: {"ini": {}, "rows": []})
    for r in L:
        g = G[(r["compania"], r["libro"], r["cuenta_contable"], r["an8"])]
        g["rows"].append(r)
        if r["mes"] and abs(r["ini"]) > 0.005 and r["mes"] not in g["ini"]:
            g["ini"][r["mes"]] = r["ini"]
    mD, out = fd[:7], {}
    for k, g in G.items():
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
        out[k] = (ant, sum(r["deb"] for r in en), sum(r["cre"] for r in en))
    return out


def anulaciones(df, res_m: list, tol: float) -> int:
    """Compensa anulaciones y reclasificaciones en libros (idéntico al módulo SQLite original)."""
    import pandas as _pd
    G = defaultdict(list)
    for i, t in enumerate(res_m):
        b = str(df["BATCH"].iat[i] or "")
        if not t[5] and t[3] != "Facturado" and b:
            G[(df["COMPANIA"].iat[i], b, es_libro_aa(df["LB"].iat[i]))].append(i)
    n = 0
    v = lambda i: -float(df["SALDO"].iat[i])

    def marca(L, bt, aa=True):
        nonlocal n
        cta = {str(df["CTA CONTABLE"].iat[i]) for i in L}
        et = ETAPA_ANUL if len(cta) == 1 else ETAPA_RECL
        for i in L:
            t = res_m[i]
            ob = f"{et}: {len(L)} movimiento(s) suman 0 · cuenta(s) {', '.join(sorted(cta))}"
            if aa:
                res_m[i] = (t[0], t[1], f"BATCH {bt}", "Facturado", 0.0, et, ob, t[7])
            else:
                res_m[i] = (t[0], t[1], t[2], "No facturado", t[4], "", (ob + f" · libro {df['LB'].iat[i]}: informativo, sigue no facturado")[:500], t[7])
        if aa:
            n += 1

    for (_co, bt, aa), L in G.items():
        if len(L) < 2:
            continue
        if abs(round(sum(v(i) for i in L), 2)) <= tol and any(v(i) > 0 for i in L) and any(v(i) < 0 for i in L):
            marca(L, bt, aa)
            continue
        libres = sorted(L, key=lambda i: -abs(v(i)))
        usados = set()
        for i in libres:
            if i in usados or v(i) <= 0:
                continue
            par = [j for j in libres if j not in usados and j != i and v(j) < 0 and abs(round(v(i) + v(j), 2)) <= tol]
            if par:
                par.sort(key=lambda j: (str(df["CTA CONTABLE"].iat[j]) != str(df["CTA CONTABLE"].iat[i]), j))
                usados |= {i, par[0]}
                marca([i, par[0]], bt, aa)

    fe = _pd.to_datetime(df["FECHA"], errors="coerce")
    G2 = defaultdict(list)
    for i, t in enumerate(res_m):
        if t[5] or t[3] == "Facturado" or (t[6] or "").startswith(ANULES) or abs(v(i)) <= tol:
            continue
        a8 = str(df["AN8"].iat[i] or "").strip()
        if a8:
            G2[(df["COMPANIA"].iat[i], a8, str(df["CTA CONTABLE"].iat[i]), es_libro_aa(df["LB"].iat[i]))].append(i)
    for (_co, a8, cta, aa), L in G2.items():
        pos_ = sorted([i for i in L if v(i) > 0], key=lambda i: (fe.iat[i], i))
        neg = [i for i in L if v(i) < 0]
        usados = set()
        for i in pos_:
            c_ = [
                j for j in neg
                if j not in usados and abs(round(v(i) + v(j), 2)) <= tol
                and _pd.notna(fe.iat[i]) and _pd.notna(fe.iat[j])
                and abs((fe.iat[j] - fe.iat[i]).days) <= DIAS_ANUL
            ]
            if not c_:
                continue
            j = min(c_, key=lambda j: (abs((fe.iat[j] - fe.iat[i]).days), j))
            usados.add(j)
            ref = lambda k: f"{df['DOC'].iat[k] or ''} {df['GLDOC'].iat[k] or ''}".strip() or f"BATCH {df['BATCH'].iat[k]}"
            ob = f"{ETAPA_ANUL_T}: {ref(i)} (BATCH {df['BATCH'].iat[i]}) y {ref(j)} (BATCH {df['BATCH'].iat[j]}) suman 0 · AN8 {a8} · cuenta {cta}"
            for k in (i, j):
                t = res_m[k]
                if aa:
                    res_m[k] = (t[0], t[1], f"BATCH {df['BATCH'].iat[i]}", "Facturado", 0.0, ETAPA_ANUL_T, ob[:500], t[7])
                else:
                    res_m[k] = (t[0], t[1], t[2], "No facturado", t[4], "", (ob + f" · libro {df['LB'].iat[k]}: informativo, sigue no facturado")[:500], t[7])
            if aa:
                n += 1
    return n


def FD_TXT(f: str) -> str:
    MES = ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre", "octubre", "noviembre", "diciembre"]
    try:
        return f"{int(f[8:10]):02d} de {MES[int(f[5:7]) - 1]} de {f[:4]}"
    except (ValueError, IndexError, TypeError):
        return f or ""


# ------------------------------------------------------------------ Lectura de hojas Excel/CSV
def fila_no_vacia(row) -> bool:
    for x in row:
        if x is None or x == "":
            continue
        if isinstance(x, str):
            s = x.strip()
            if not s or s.lower() in ("nan", "none"):
                continue
        return True
    return False


def iter_tabla_idx(archivo, nombre: str, claves: List[str]):
    hojas = _dd._iter_hojas(archivo, nombre)
    for _hoja, it in hojas:
        it = iter(it)
        for _ in range(15):
            try:
                r = next(it)
            except StopIteration:
                break
            ks = [_cab(x) for x in r]
            if all(k in ks for k in claves):
                col_idx = {k: j for j, k in enumerate(ks) if k}

                def _gen():
                    try:
                        for row in it:
                            if fila_no_vacia(row):
                                yield row
                    finally:
                        hojas.close()

                return col_idx, _gen()
    hojas.close()
    return None


def col_val(row, col_idx: Dict[str, int], k: str):
    j = col_idx.get(k)
    return row[j] if (j is not None and j < len(row)) else None


def leer_tabla(archivo, nombre: str, claves: List[str]):
    res = iter_tabla_idx(archivo, nombre, claves)
    if res is None:
        return None
    col_idx, gen = res
    items = list(col_idx.items())
    return [{k: (row[j] if j < len(row) else None) for k, j in items} for row in gen]
