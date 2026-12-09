# -*- coding: utf-8 -*-
"""Conciliador de facturas (DIAN vs Auxiliar contable) · 6.15.0

Motor de cruce tomado del script del usuario «conciliacion_dian_auxiliar.py» (misma cascada y reglas), sin la parte de
ventanas (tkinter) ni el guardado en Excel: aquí el módulo Ingresos vs DIAN le entrega la base de trabajo ya armada
(auxiliar + No FACTURA por BATCH + Valor DIAN + Estado DIAN) y guarda el resultado en su base.

Cambios frente al script original (solo de integración, no de reglas):
  · Los parámetros (tolerancia, compañía especial y su factor) los fija `ejecutar()` desde Control › Parámetros.
  · `ejecutar()` acepta cruces MANUALES (movimiento → factura) que se asignan antes de la cascada con la etapa «Manual».

Flujo secuencial (cascada):
  Prioridades 1-3 (factura directa / BATCH / BATCH + tercero-documento)
  -> Variable 1 -> Variable 2 (TC) -> Variable 3 (RR/FX compañía especial, 45%)
  -> Variable 4 (RR) -> Variable 5 (Uso No Autorizado + F7)
  -> Búsqueda de complementos -> Pendiente / No facturado
Un movimiento asignado por una etapa NUNCA es sobrescrito por una posterior."""

import itertools
import re
import unicodedata
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime

import numpy as np
import pandas as pd

# =============================================================================
# 0. PARÁMETROS (los fija ejecutar() desde los parámetros del módulo)
# =============================================================================
TOLERANCIA = 1.00
SIGNO_INGRESO = -1
COMPANIA_ESPECIAL = "00995"
FACTOR_COMPANIA_ESPECIAL = 0.45
DOCS_REGLA_ESPECIAL = ("RR", "FX")
DOC_TC = "TC"
DOC_F7 = "F7"
DOCS_VARIABLE_4 = ("RR",)
COLUMNA_LLAVE_VAR1 = "CTA CONTABLE"
USAR_SALDO_RECALCULADO = True
TEXTO_USO_NO_AUTORIZADO = "USO NO AUTORIZADO"
TRATAR_NO_AUTORIZADO_COMO_CERO_DESDE_VAR1 = True
VAR3_SUMAR_YA_ASIGNADOS_MISMA_FACTURA = True
VAR4_SUMAR_W_POR_FILA = False
COMPLEMENTO_DOCS = ("RR", "FX")
DOCS_COMPLEMENTO_FECHA_AN8 = None
TC_BUSCAR_ORIGINAL = True
TC_BUSCAR_NUMERO_EN_CONCEPTO = True
TC_ACEPTAR_SOLO_POR_VALOR = False
NIVELES_AFINIDAD = [("AN8", "FECHA"), ("AN8", "GLDOC"), ("GLDOC", "FECHA"), ("AN8",), ("PROYECTO", "FECHA")]
MAX_CANDIDATOS_COMBINACION = 18
MAX_TAMANO_COMBINACION = 4
PERMITIR_MATCH_AMBIGUO = False
CERO = 0.005                      # 6.17.9: «valor cero» es menos de medio centavo (antes la tolerancia: las facturas de $1 no cruzaban)
COLUMNA_CUENTA_RESUMEN = "CTA CONTABLE"

COLUMNAS_ESPERADAS = [
    "COMPANIA", "SUC", "CIU", "GLAID", "AN8", "CEDULANOMBRE", "FECHA", "LB",
    "CUENT", "GLDOC", "GLGL", "DOC", "HC", "PROYECTO", "BATCH", "No FACTURA",
    "CONCEPTO", "CTA CONTABLE", "INI", "DEB", "CRE", "SALDO", "Valor DIAN",
    "Estado DIAN", "Variable 1", "Variable 2", "Variable 3", "Variable 4",
    "Variable 5", "USUARIO", "AREA",
]
COLUMNAS_CRITICAS = [
    "COMPANIA", "AN8", "FECHA", "CUENT", "GLDOC", "DOC", "PROYECTO", "BATCH",
    "No FACTURA", "CTA CONTABLE", "INI", "DEB", "CRE", "SALDO", "Valor DIAN",
    "Estado DIAN",
]
COLUMNAS_VARIABLES = ["Variable 1", "Variable 2", "Variable 3", "Variable 4", "Variable 5"]
COLUMNAS_NUMERICAS = ["INI", "DEB", "CRE", "SALDO", "Valor DIAN"]

ETAPA_MANUAL = "Manual"
ETAPA_DIRECTA = "Coincidencia directa por factura"
ETAPA_BATCH = "Coincidencia por BATCH"
ETAPA_BATCH_TERCERO = "Coincidencia por BATCH + tercero/documento"
ETAPA_V1 = "Variable 1"
ETAPA_V2 = "Variable 2 - TC"
ETAPA_V3 = "Variable 3 - RR/FX compañía especial"
ETAPA_V4 = "Variable 4 - RR"
ETAPA_V5 = "Variable 5 - Uso No Autorizado + F7"
ETAPA_COMPL = "Complemento"
ETAPA_BASE = "Coincidencia por No FACTURA"

FRASES = {
    ETAPA_MANUAL: "Conciliado manualmente",
    ETAPA_DIRECTA: "Conciliado por coincidencia directa de factura",
    ETAPA_BASE: "Factura identificada por coincidencia de No FACTURA",
    ETAPA_BATCH: "Conciliado por coincidencia de BATCH",
    ETAPA_BATCH_TERCERO: "Conciliado por BATCH + tercero/documento",
    ETAPA_V1: "Conciliado por Variable 1",
    ETAPA_V2: "Conciliado por Variable 2 - TC",
    ETAPA_V3: "Conciliado por Variable 3 - RR/FX compañía especial",
    ETAPA_V4: "Conciliado por Variable 4 - RR",
    ETAPA_V5: "Conciliado por Variable 5 - Uso No Autorizado + F7",
}


class ColumnasFaltantes(Exception):
    """Se lanza cuando la base no trae las columnas críticas."""


def _log(msg):
    pass


@dataclass
class Contexto:
    df: pd.DataFrame
    tol: float
    arr: dict = field(default_factory=dict)
    filas_por_factura: dict = field(default_factory=dict)
    w_factura: dict = field(default_factory=dict)
    comp_factura: dict = field(default_factory=dict)
    numeros_tc: set = field(default_factory=set)
    movimientos_asignados: dict = field(default_factory=dict)
    filas_grupo: dict = field(default_factory=lambda: defaultdict(list))
    facturas_conciliadas: set = field(default_factory=set)
    etapas: dict = field(default_factory=dict)
    etapa_grupo: dict = field(default_factory=dict)
    factor: dict = field(default_factory=dict)
    tc_original: dict = field(default_factory=dict)
    tc_vinculadas: set = field(default_factory=set)
    no_facturado: set = field(default_factory=set)
    motivos: dict = field(default_factory=lambda: defaultdict(list))
    traza: list = field(default_factory=list)
    alertas: list = field(default_factory=list)
    n_registros_iniciales: int = 0
    saldo_inicial: float = 0.0
    archivo_origen: str = ""


def _clave_columna(nombre):
    s = unicodedata.normalize("NFKD", str(nombre))
    s = "".join(c for c in s if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", s).strip().upper()


def validar_columnas(df):
    mapa = {_clave_columna(c): c for c in COLUMNAS_ESPERADAS}
    renombre = {}
    for c in df.columns:
        k = _clave_columna(c)
        if k in mapa:
            renombre[c] = mapa[k]
    df = df.rename(columns=renombre)
    faltan = [c for c in COLUMNAS_CRITICAS if c not in df.columns]
    if faltan:
        raise ColumnasFaltantes("La base no tiene las columnas críticas: " + ", ".join(faltan))
    if COLUMNA_LLAVE_VAR1 not in df.columns:
        raise ColumnasFaltantes("Falta la columna llave de Variable 1: %s" % COLUMNA_LLAVE_VAR1)
    return df


def crear_id_movimiento(df):
    df = df.copy()
    df["MOVIMIENTO_ID"] = ["MOV_%06d" % (i + 1) for i in range(len(df))]
    return df


def _txt(serie):
    s = serie.astype(object).where(serie.notna(), "")
    s = s.astype(str).str.strip().str.replace(r"\.0+$", "", regex=True)
    return s.where(~s.str.lower().isin(["nan", "none", "nat"]), "")


def preparar_datos(df_in, tol=TOLERANCIA, archivo_origen=""):
    df = crear_id_movimiento(df_in.copy().reset_index(drop=True))
    alertas = []
    for c in COLUMNAS_NUMERICAS:
        orig = df[c]
        num = pd.to_numeric(orig, errors="coerce")
        malos = int((num.isna() & orig.notna() & (orig.astype(str).str.strip() != "")).sum())
        if malos:
            alertas.append("Columna %s: %d valores no numéricos se tomaron como 0." % (c, malos))
        df[c] = num.fillna(0.0)
    calc = df["INI"] + df["DEB"] + df["CRE"]
    n_dif = int(((calc - df["SALDO"]).abs() > tol).sum())
    if n_dif:
        alertas.append("SALDO difiere de INI+DEB+CRE en %d filas (%s)." % (
            n_dif, "se usa el recalculado" if USAR_SALDO_RECALCULADO else "se usa SALDO del archivo"))
    df["_V"] = calc if USAR_SALDO_RECALCULADO else df["SALDO"]
    fact = _txt(df["No FACTURA"])
    df["_FACT"] = fact.where(~fact.isin(["", "0"]), "")
    comp = _txt(df["COMPANIA"])
    df["_COMP"] = comp.where(~comp.str.isdigit(), comp.str.zfill(5))
    df["_DOC"] = _txt(df["DOC"]).str.upper()
    df["_AN8"] = _txt(df["AN8"])
    df["_GLDOC"] = _txt(df["GLDOC"])
    df["_BATCH"] = _txt(df["BATCH"])
    df["_PROY"] = _txt(df["PROYECTO"])
    df["_CUENT"] = _txt(df["CUENT"])
    df["_K3"] = _txt(df[COLUMNA_LLAVE_VAR1])
    df["_CONC"] = _txt(df["CONCEPTO"]) if "CONCEPTO" in df.columns else ""
    df["_FECHA"] = pd.to_datetime(df["FECHA"], errors="coerce").dt.strftime("%Y-%m-%d").fillna("")
    estado = _txt(df["Estado DIAN"])
    est_norm = estado.map(lambda s: unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().upper())
    df["_NOAUT"] = est_norm.str.contains(TEXTO_USO_NO_AUTORIZADO, regex=False)
    df["_W0"] = df["Valor DIAN"]
    df["_W"] = np.where(df["_NOAUT"] & TRATAR_NO_AUTORIZADO_COMO_CERO_DESDE_VAR1, 0.0, df["Valor DIAN"])
    ctx = Contexto(df=df, tol=tol, alertas=alertas, archivo_origen=archivo_origen)
    ctx.n_registros_iniciales = len(df)
    ctx.saldo_inicial = float(df["_V"].sum())
    ctx.arr = {
        "V": df["_V"].to_numpy(), "W": df["_W"].to_numpy(), "FACT": df["_FACT"].to_numpy(),
        "DOC": df["_DOC"].to_numpy(), "COMP": df["_COMP"].to_numpy(), "AN8": df["_AN8"].to_numpy(),
        "FECHA": df["_FECHA"].to_numpy(), "BATCH": df["_BATCH"].to_numpy(),
        "GLDOC": df["_GLDOC"].to_numpy(), "PROYECTO": df["_PROY"].to_numpy(),
        "CUENT": df["_CUENT"].to_numpy(),
        "CONCEPTO": df["_CONC"].to_numpy() if "CONCEPTO" in df.columns else np.array([""] * len(df)),
        "NOAUT": df["_NOAUT"].to_numpy(),
        "CUENTA": _txt(df[COLUMNA_CUENTA_RESUMEN]).to_numpy(),
    }
    a = ctx.arr
    por_fact = defaultdict(list)
    for i, F in enumerate(a["FACT"]):
        if F != "":
            por_fact[F].append(i)
    for F, pos in por_fact.items():
        ctx.filas_por_factura[F] = pos
        w = a["W"][pos]
        ctx.w_factura[F] = float(w[np.argmax(np.abs(w))])
        ctx.comp_factura[F] = a["COMP"][pos[0]]
        if all(a["DOC"][p] == DOC_TC for p in pos):
            ctx.numeros_tc.add(F)
    return ctx


def _resid(esperado, suma_saldo):
    return esperado - SIGNO_INGRESO * suma_saldo


def _mask_libres(ctx):
    n = len(ctx.df)
    return np.fromiter((i not in ctx.movimientos_asignados for i in range(n)), dtype=bool, count=n)


def _componentes_grupo(ctx, g):
    bruto = esperado = 0.0
    es_nota = g in ctx.numeros_tc or g in getattr(ctx, "notas", ())      # 6.17.5: no usar «tc» (el ciclo de abajo lo reescribe)
    if g in ctx.w_factura and not es_nota:
        bruto += ctx.w_factura[g]
        esperado += ctx.w_factura[g] * ctx.factor.get(g, 1.0)
    for F2 in getattr(ctx, "grupo_extra", {}).get(g, []):
        s2 = -1 if _es_nota(ctx, F2) else 1
        bruto += s2 * abs(ctx.w_factura[F2]); esperado += s2 * abs(ctx.w_factura[F2]) * ctx.factor.get(F2, 1.0)
    for tc, orig in ctx.tc_original.items():
        if orig == g:
            bruto -= abs(ctx.w_factura[tc])
            esperado -= abs(ctx.w_factura[tc])
    if es_nota and ctx.tc_original.get(g) is None:
        bruto -= abs(ctx.w_factura[g])
        esperado -= abs(ctx.w_factura[g]) * ctx.factor.get(g, 1.0)          # 6.17.10: nota que reversa un ingreso al 45 %
    return bruto, esperado


def _aux_por_cuenta(ctx, idx):
    a = ctx.arr
    out = defaultdict(float)
    for i in idx:
        out[a["CUENTA"][i] or "(sin cuenta)"] += SIGNO_INGRESO * float(a["V"][i])
    return dict(out)


def _dif_grupo(ctx, g):
    idx = ctx.filas_grupo.get(g, [])
    suma = float(ctx.arr["V"][idx].sum()) if idx else 0.0
    return _resid(_componentes_grupo(ctx, g)[1], suma)


def _asignar(ctx, idxs, grupo, etapa, motivo):
    nuevas = []
    for i in idxs:
        actual = ctx.movimientos_asignados.get(i)
        if actual is None:
            nuevas.append(i)
        elif actual != grupo:
            ctx.alertas.append("Conflicto evitado: %s ya asignado a %s; se intentó %s (%s)." % (
                ctx.df.at[i, "MOVIMIENTO_ID"], actual, grupo, etapa))
    if not nuevas:
        return 0
    antes = _dif_grupo(ctx, grupo)
    for i in nuevas:
        ctx.movimientos_asignados[i] = grupo
        ctx.filas_grupo[grupo].append(i)
        ctx.etapas[i] = etapa
    despues = _dif_grupo(ctx, grupo)
    ctx.etapa_grupo.setdefault(grupo, etapa)
    a = ctx.arr
    batch_fact = sorted({a["BATCH"][j] for j in ctx.filas_por_factura.get(grupo, [])})
    for i in nuevas:
        ctx.traza.append({
            "MOVIMIENTO_ID": ctx.df.at[i, "MOVIMIENTO_ID"], "variable_origen": etapa,
            "factura_asignada": grupo, "batch_origen": a["BATCH"][i],
            "batch_factura": ", ".join(batch_fact[:6]), "SALDO": a["V"][i],
            "diferencia_antes": antes, "diferencia_despues": despues, "motivo_asignacion": motivo})
    return len(nuevas)


def _permitido_complemento(ctx, j):
    return COMPLEMENTO_DOCS is None or ctx.arr["DOC"][j] in COMPLEMENTO_DOCS


def _buscar_subconjunto(ctx, pool, falta):
    tol, V, B = ctx.tol, ctx.arr["V"], ctx.arr["BATCH"]
    ing = {j: SIGNO_INGRESO * V[j] for j in pool}

    def _res(lista, nombre):
        if len(lista) == 1:
            return {"estado": "OK", "filas": list(lista[0]), "metodo": nombre}
        return {"estado": "AMBIGUO", "filas": list(lista[0]), "metodo": nombre,
                "detalle": "%d soluciones equivalentes (%s)" % (len(lista), nombre)}

    unicos = [[j] for j in pool if abs(round(ing[j] - falta, 2)) <= tol]
    if unicos:
        return _res(unicos, "movimiento único")
    por_batch = defaultdict(list)
    for j in pool:
        por_batch[B[j]].append(j)
    lotes = [v for v in por_batch.values() if len(v) > 1 and abs(round(sum(ing[j] for j in v) - falta, 2)) <= tol]
    if lotes:
        return _res(lotes, "BATCH completo")
    if len(pool) > 1 and abs(round(sum(ing.values()) - falta, 2)) <= tol:
        return {"estado": "OK", "filas": list(pool), "metodo": "grupo completo"}
    nz = [j for j in pool if abs(ing[j]) > CERO]
    if 2 <= len(nz) <= MAX_CANDIDATOS_COMBINACION:
        for k in range(2, min(MAX_TAMANO_COMBINACION, len(nz)) + 1):
            sols = [c for c in itertools.combinations(nz, k) if abs(round(sum(ing[j] for j in c) - falta, 2)) <= tol]
            if sols:
                return _res(sols, "combinación de %d movimientos" % k)
    return None


def _es_nota(ctx, F):
    return F in ctx.numeros_tc or F in getattr(ctx, "notas", ())

def coincidencia_directa(ctx):
    """6.17.6 · También la nota (TC o nota crédito de la DIAN) con SU número: el número que trae el informe ERP por BATCH
    es el correcto, así la nota se cruza con su nota de la DIAN (−|W|) y no se amarra a la factura original."""
    n = 0
    for F, idx in ctx.filas_por_factura.items():
        w = ctx.w_factura[F]
        if abs(w) <= CERO:
            continue
        nota = _es_nota(ctx, F)
        if nota: w = -abs(w)
        libres = [i for i in idx if i not in ctx.movimientos_asignados]
        if libres and abs(_resid(w, ctx.arr["V"][libres].sum())) <= ctx.tol:
            _asignar(ctx, libres, F, ETAPA_DIRECTA, "Valor DIAN = suma de saldos con el mismo No FACTURA")
            n += 1
        elif (libres and nota and COMPANIA_ESPECIAL != "__ninguna__" and any(ctx.arr["COMP"][i] == COMPANIA_ESPECIAL for i in libres)
              and abs(_resid(w * FACTOR_COMPANIA_ESPECIAL, ctx.arr["V"][libres].sum())) <= ctx.tol):
            # 6.17.10 · la nota (TC) reversa un ingreso de la compañía con factor: en libros reversa el 45 % de la nota de la DIAN
            ctx.factor[F] = FACTOR_COMPANIA_ESPECIAL
            _asignar(ctx, libres, F, ETAPA_DIRECTA, "Nota: libros reversa el %g%% del Valor DIAN (compañía con factor)" % (FACTOR_COMPANIA_ESPECIAL * 100))
            n += 1
    return n


def coincidencia_batch(ctx):
    a, tol = ctx.arr, ctx.tol
    por_batch = defaultdict(list)
    for i in range(len(ctx.df)):
        if a["FACT"][i] == "" and a["BATCH"][i] != "":
            por_batch[a["BATCH"][i]].append(i)
    n = 0
    for etapa, cols in ((ETAPA_BATCH, ()), (ETAPA_BATCH_TERCERO, ("AN8",)), (ETAPA_BATCH_TERCERO, ("GLDOC",))):
        for F, idx in ctx.filas_por_factura.items():
            w = ctx.w_factura[F]
            if F in ctx.numeros_tc or abs(w) <= CERO or F in ctx.filas_grupo:
                continue
            if _es_nota(ctx, F): w = -abs(w)
            base = [i for i in idx if i not in ctx.movimientos_asignados]
            if not base:
                continue
            batches = {a["BATCH"][i] for i in base if a["BATCH"][i] != ""}
            claves = {tuple(a[c][i] for c in cols) for i in base}
            extra = [j for b in batches for j in por_batch.get(b, [])
                     if j not in ctx.movimientos_asignados and _permitido_complemento(ctx, j)
                     and tuple(a[c][j] for c in cols) in claves]
            extra = [j for j in dict.fromkeys(extra) if j not in base]
            if extra and abs(_resid(w, a["V"][base + extra].sum())) <= tol:
                _asignar(ctx, base + extra, F, etapa, "Factura + movimientos sin factura del mismo BATCH%s" % (
                    " y " + "/".join(cols) if cols else ""))
                n += 1
    return n


def calcular_variable_1(ctx):
    df, tol, a = ctx.df, ctx.tol, ctx.arr
    con = (df["_FACT"] != "").to_numpy()
    suma = df.groupby(["_FACT", "_GLDOC", "_K3"])["_V"].transform("sum").to_numpy()
    df["_VAR1"] = np.where(con, a["W"] - SIGNO_INGRESO * suma, np.nan)
    ok = (con & (np.abs(a["W"]) > CERO) & (np.abs(df["_VAR1"].to_numpy()) <= tol)
          & (a["DOC"] != DOC_TC) & _mask_libres(ctx))
    n = 0
    for (F, gl, k3), sub in df[ok].groupby(["_FACT", "_GLDOC", "_K3"]):
        if F in ctx.numeros_tc:
            continue
        libres = [int(i) for i in sub.index if i not in ctx.movimientos_asignados]
        if libres:
            n += bool(_asignar(ctx, libres, F, ETAPA_V1,
                               "Valor DIAN + saldos (factura, GLDOC, %s) = 0" % COLUMNA_LLAVE_VAR1))
    return n


def _buscar_factura_original_tc(ctx, f_tc):
    a, tol = ctx.arr, ctx.tol
    idx = ctx.filas_por_factura[f_tc]
    w_tc = abs(ctx.w_factura[f_tc])
    comps = {a["COMP"][i] for i in idx}
    cands = [F for F, w in ctx.w_factura.items()
             if F != f_tc and F not in ctx.numeros_tc and F not in ctx.tc_vinculadas
             and abs(abs(w) - w_tc) <= tol and ctx.comp_factura[F] in comps]
    if not cands:
        return None
    if TC_BUSCAR_NUMERO_EN_CONCEPTO:
        conc = " ".join(a["CONCEPTO"][i] for i in idx)
        c1 = [F for F in cands if len(F) >= 4 and F in conc]
        if len(c1) == 1:
            return c1[0]
    for col in ("AN8", "BATCH", "PROYECTO"):
        ref = {a[col][i] for i in idx if a[col][i] != ""}
        c2 = [F for F in cands if any(a[col][j] in ref for j in ctx.filas_por_factura[F])]
        if len(c2) == 1:
            return c2[0]
        if len(c2) > 1:
            cands = c2
    return cands[0] if (TC_ACEPTAR_SOLO_POR_VALOR and len(cands) == 1) else None


def calcular_variable_2(ctx):
    df, tol, a = ctx.df, ctx.tol, ctx.arr
    libres = _mask_libres(ctx)
    es_tc = (a["DOC"] == DOC_TC) & (a["FACT"] != "")
    suma_f = df.groupby("_FACT")["_V"].transform("sum").to_numpy()
    tc_val = a["W"] + SIGNO_INGRESO * suma_f
    df["_VAR2"] = np.where(es_tc & libres, tc_val, df["_VAR1"].to_numpy())
    ok = es_tc & libres & (np.abs(a["W"]) > CERO) & (np.abs(tc_val) <= tol)
    por_f = defaultdict(list)
    for i in np.flatnonzero(ok):
        por_f[a["FACT"][i]].append(int(i))
    n = 0
    for F, filas in por_f.items():
        grupo = F
        if F in ctx.numeros_tc:
            orig = _buscar_factura_original_tc(ctx, F) if TC_BUSCAR_ORIGINAL else None
            ctx.tc_original[F] = orig
            if orig:
                ctx.tc_vinculadas.add(orig)
                grupo = orig
            else:
                ctx.motivos[F].append("TC conciliada por sí sola; factura original no identificada")
        n += bool(_asignar(ctx, filas, grupo, ETAPA_V2,
                           "TC: Valor DIAN - saldos por factura = 0%s" % (
                               "; factura original %s" % grupo if grupo != F else "")))
    return n


def _grupo_fecha_tercero(ctx, i, F, grupos, docs_sin_factura=None):
    docs_sin_factura = DOCS_COMPLEMENTO_FECHA_AN8 if docs_sin_factura is None else docs_sin_factura
    a = ctx.arr
    pos = []
    for j in grupos.get((a["FECHA"][i], a["AN8"][i]), []):
        j = int(j)
        asig = ctx.movimientos_asignados.get(j)
        if asig is not None and not (VAR3_SUMAR_YA_ASIGNADOS_MISMA_FACTURA and asig == F):
            continue
        if a["FACT"][j] == "":
            if docs_sin_factura is not None and a["DOC"][j] not in docs_sin_factura:
                continue
        elif a["FACT"][j] != F:
            continue
        pos.append(j)
    return pos


def factor_nit_fecha(ctx, dian, margen=0):
    """6.17.7 · Variable 3 por NIT y fecha (compañía con factor, p. ej. 45 %): los ingresos de libros de la compañía con
    factor no siempre traen su factura por BATCH. Para cada NIT receptor y día de la DIAN, sobre lo libre de libros de esa
    compañía con el mismo NIT y fecha (± margen):
      1. por factura: una línea o varios movimientos que suman el factor × Valor DIAN (sin ambigüedad);
      2. por día: lo que queda de la DIAN de ese NIT ese día × factor = lo que queda de libros de ese NIT ese día."""
    if COMPANIA_ESPECIAL == "__ninguna__" or not dian or "_NIT" not in ctx.df.columns: return 0
    a, tol, f = ctx.arr, ctx.tol, FACTOR_COMPANIA_ESPECIAL
    nits = ctx.df["_NIT"].to_numpy(); fe = pd.to_datetime(ctx.df["_FECHA"], errors="coerce")
    por_nit = defaultdict(list)
    for j in range(len(ctx.df)):
        if j not in ctx.movimientos_asignados and a["COMP"][j] == COMPANIA_ESPECIAL and nits[j]: por_nit[nits[j]].append(j)
    dias = defaultdict(list)
    for F, d in dian.items():
        if F in ctx.filas_grupo or not d.get("nit") or abs(float(d.get("valor") or 0)) <= CERO: continue
        dias[(d["nit"], str(d.get("fecha") or "")[:10])].append(F)
    sg = lambda F: -1 if _es_nota(ctx, F) else 1                 # 6.17.10: también la nota crédito al 45 %
    def prep(F):
        if F not in ctx.w_factura or abs(ctx.w_factura[F]) <= tol:
            ctx.w_factura[F] = float(dian[F]["valor"]); ctx.filas_por_factura.setdefault(F, []); ctx.comp_factura[F] = COMPANIA_ESPECIAL
        ctx.factor[F] = f
    n = 0
    for (nt, fd), Fs in dias.items():
        try: f0 = pd.Timestamp(fd)
        except Exception: continue
        libres = lambda: [j for j in por_nit.get(nt, []) if j not in ctx.movimientos_asignados and pd.notna(fe[j]) and abs((fe[j] - f0).days) <= margen]
        for F in sorted(Fs, key=lambda F: -float(dian[F]["valor"])):
            L = libres()
            if not L: break
            r = _buscar_subconjunto(ctx, L, round(sg(F) * float(dian[F]["valor"]) * f, 2))
            if r and r["estado"] == "OK":
                prep(F); n += bool(_asignar(ctx, r["filas"], F, ETAPA_V3, "%g%% del Valor DIAN = %s del mismo NIT y día" % (f * 100, r["metodo"])))
        rest, L = [F for F in Fs if F not in ctx.filas_grupo], libres()
        if rest and L:
            obj = f * sum(sg(F) * float(dian[F]["valor"]) for F in rest)
            if abs(round(SIGNO_INGRESO * float(a["V"][L].sum()) - obj, 2)) <= tol:
                g = max(rest, key=lambda F: float(dian[F]["valor"]))
                for F in rest: prep(F)
                ctx.grupo_extra[g] = [F for F in rest if F != g]
                n += bool(_asignar(ctx, L, g, ETAPA_V3, "%g%% de %d factura(s) de la DIAN del NIT ese día = %d movimiento(s) de libros del NIT ese día" % (f * 100, len(rest), len(L))))
    return n

def calcular_variable_3(ctx):
    df, tol, a = ctx.df, ctx.tol, ctx.arr
    f = FACTOR_COMPANIA_ESPECIAL
    df["_VAR3"] = df["_VAR2"]
    cand = np.flatnonzero((a["COMP"] == COMPANIA_ESPECIAL) & np.isin(a["DOC"], DOCS_REGLA_ESPECIAL)
                          & (a["FACT"] != "") & _mask_libres(ctx))
    grupos = df.groupby(["_FECHA", "_AN8"]).indices
    n = 0
    for i in cand:
        i = int(i)
        F, w = a["FACT"][i], a["W"][i]
        if i in ctx.movimientos_asignados or abs(w) <= CERO or F in ctx.numeros_tc:
            continue
        esperado = w * f
        propio = _resid(esperado, a["V"][i])
        df.at[i, "_VAR3"] = propio
        if abs(propio) <= tol:
            ctx.factor[F] = f
            n += bool(_asignar(ctx, [i], F, ETAPA_V3, "Saldo del movimiento = %g%% del Valor DIAN" % (f * 100)))
            continue
        pos = _grupo_fecha_tercero(ctx, i, F, grupos)
        r = _resid(esperado, a["V"][pos].sum())
        df.at[i, "_VAR3"] = r
        if abs(r) <= tol:
            ctx.factor[F] = f
            libres = [j for j in pos if j not in ctx.movimientos_asignados]
            n += bool(_asignar(ctx, libres, F, ETAPA_V3,
                               "%g%% del Valor DIAN = saldo propio + complementos del mismo FECHA/AN8" % (f * 100)))
    return n


def calcular_variable_4(ctx):
    df, tol, a = ctx.df, ctx.tol, ctx.arr
    df["_VAR4"] = df["_VAR3"]
    especial = (a["COMP"] == COMPANIA_ESPECIAL) & np.isin(a["DOC"], DOCS_REGLA_ESPECIAL)
    cand = np.flatnonzero(np.isin(a["DOC"], DOCS_VARIABLE_4) & (a["FACT"] != "") & ~especial & _mask_libres(ctx))
    grupos = df.groupby(["_FECHA", "_AN8"]).indices
    n = 0
    for i in cand:
        i = int(i)
        F, w = a["FACT"][i], a["W"][i]
        if i in ctx.movimientos_asignados or abs(w) <= CERO or F in ctx.numeros_tc:
            continue
        propio = _resid(w, a["V"][i])
        df.at[i, "_VAR4"] = propio
        if abs(propio) <= tol:
            n += bool(_asignar(ctx, [i], F, ETAPA_V4, "Valor DIAN + saldo del RR = 0"))
            continue
        pos = _grupo_fecha_tercero(ctx, i, F, grupos)
        w_g = float(sum(a["W"][j] for j in pos)) if VAR4_SUMAR_W_POR_FILA else w
        r = _resid(w_g, a["V"][pos].sum())
        df.at[i, "_VAR4"] = r
        if abs(r) <= tol:
            libres = [j for j in pos if j not in ctx.movimientos_asignados]
            n += bool(_asignar(ctx, libres, F, ETAPA_V4, "Valor DIAN + saldos RR del mismo FECHA/AN8 = 0"))
    return n


def calcular_variable_5(ctx):
    df, tol, a = ctx.df, ctx.tol, ctx.arr
    df["_VAR5"] = df["_VAR4"]
    f7_por_tercero = defaultdict(list)
    for j in range(len(df)):
        if a["DOC"][j] == DOC_F7:
            f7_por_tercero[a["AN8"][j]].append(j)
    n = 0
    for F, idx in ctx.filas_por_factura.items():
        if not any(a["NOAUT"][i] for i in idx):
            continue
        base = [i for i in idx if i not in ctx.movimientos_asignados]
        if not base:
            continue
        sb = float(a["V"][base].sum())
        terceros = {a["AN8"][i] for i in base}
        comps = {a["COMP"][i] for i in base}
        pool = [j for t in terceros for j in f7_por_tercero.get(t, [])
                if j not in ctx.movimientos_asignados and a["COMP"][j] in comps]
        pool = list(dict.fromkeys(pool))
        for i in base:
            df.at[i, "_VAR5"] = sb + float(a["V"][pool].sum())
        elegido, motivo = None, ""
        if abs(sb) <= tol:
            elegido, motivo = [], "Factura y su reversión ya compensadas entre sí (sin F7 adicional)"
        elif pool and abs(sb + a["V"][pool].sum()) <= tol:
            elegido, motivo = pool, "Saldo de la factura + F7 del tercero = 0"
        elif pool:
            r = _buscar_subconjunto(ctx, pool, -SIGNO_INGRESO * sb)
            if r and (r["estado"] == "OK" or PERMITIR_MATCH_AMBIGUO):
                elegido, motivo = r["filas"], "Saldo de la factura + F7 relacionado (%s) = 0" % r["metodo"]
            elif r:
                ctx.motivos[F].append("Uso No Autorizado: " + r["detalle"])
        if elegido is None:
            ctx.motivos[F].append("Uso No Autorizado sin F7 que compense el saldo")
            continue
        _asignar(ctx, base + elegido, F, ETAPA_V5, motivo)
        ctx.no_facturado.add(F)
        n += 1
    return n


def buscar_complementos(ctx):
    a, tol = ctx.arr, ctx.tol
    pool_base = [j for j in range(len(ctx.df))
                 if j not in ctx.movimientos_asignados and a["FACT"][j] == "" and _permitido_complemento(ctx, j)]
    indices = {}
    for nivel in NIVELES_AFINIDAD:
        d = defaultdict(list)
        for j in pool_base:
            d[tuple(a[c][j] for c in nivel)].append(j)
        indices[nivel] = d
    n = 0
    for F in sorted(ctx.filas_por_factura):
        w = ctx.w_factura[F]
        if F in ctx.numeros_tc or F in ctx.no_facturado or abs(w) <= CERO:
            continue
        es_esp = any(a["COMP"][i] == COMPANIA_ESPECIAL and a["DOC"][i] in DOCS_REGLA_ESPECIAL
                     for i in ctx.filas_por_factura[F])
        if es_esp:
            ctx.factor.setdefault(F, FACTOR_COMPANIA_ESPECIAL)
        if F in ctx.filas_grupo and abs(_dif_grupo(ctx, F)) <= tol:
            continue
        propias_libres = [i for i in ctx.filas_por_factura[F] if i not in ctx.movimientos_asignados]
        ref = ctx.filas_grupo.get(F, []) + propias_libres
        if not ref:
            continue
        esperado = w * ctx.factor.get(F, 1.0)
        aux = SIGNO_INGRESO * float(a["V"][ctx.filas_grupo.get(F, [])].sum())
        falta = esperado - aux
        comps = {a["COMP"][i] for i in ref}
        for nivel in NIVELES_AFINIDAD:
            claves = {tuple(a[c][i] for c in nivel) for i in ref}
            pool = [j for k in claves for j in indices[nivel].get(k, [])
                    if j not in ctx.movimientos_asignados and a["COMP"][j] in comps]
            pool = list(dict.fromkeys(propias_libres + pool))
            if not pool:
                continue
            r = _buscar_subconjunto(ctx, pool, falta)
            if r is None:
                continue
            if r["estado"] == "AMBIGUO" and not PERMITIR_MATCH_AMBIGUO:
                ctx.motivos[F].append("Complemento ambiguo (nivel %s): %s" % ("+".join(nivel), r["detalle"]))
                break
            etapa = "%s - %s (%s)" % (ETAPA_COMPL, "+".join(nivel), r["metodo"])
            if propias_libres:
                _asignar(ctx, propias_libres, F, ETAPA_BASE,
                         "Movimientos con el No FACTURA de la factura; se completan con complementos")
            _asignar(ctx, [j for j in r["filas"] if j not in propias_libres], F, etapa,
                     "Complemento exacto: faltante %.2f cubierto por %s en afinidad %s" % (
                         falta, r["metodo"], "+".join(nivel)))
            n += 1
            break
    return n


ETAPA_NIT = "Por NIT y fecha"
ETAPA_CLI = "Mismo cliente y día"
# 6.16.0 · Condiciones del Conciliador (como Concil-ia de Bancos): el usuario escoge cuáles aplicar; van en este orden.
REGLAS = [("directa", "Factura con su número", "bajo"), ("batch", "Factura + su BATCH", "bajo"), ("v1", "Factura + documento + cuenta", "bajo"),
          ("tc", "Nota crédito (TC) con su factura", "medio"), ("factor", "Compañía con factor (45 %)", "medio"),
          ("rr", "Recibos RR del mismo día y cliente", "medio"), ("noaut", "Uso no autorizado", "medio"),
          ("nitfecha", "Mismo NIT y fecha", "medio"), ("cliente", "Mismo cliente y día (varias facturas)", "medio"),
          ("compl", "Completar con otros movimientos", "alto"), ("anul", "Anulaciones y reclasificaciones", "bajo")]
REGLAS_DEF = [k for k, _, _ in REGLAS]

def _iniciar_variables(ctx):
    for k in range(1, 6):
        if "_VAR%d" % k not in ctx.df.columns: ctx.df["_VAR%d" % k] = np.nan

def por_nit_fecha(ctx, dian, margen=0):
    """6.16.0 · Factura de la DIAN aún sin conciliar ↔ ingresos libres del MISMO NIT (NIT receptor = NIT de DESCRIPCION_AN8) con
    fecha igual a la de emisión (± margen de días). Primero: única factura del NIT ese día y la suma de sus movimientos es igual.
    Luego: un movimiento, un BATCH completo o una combinación que sume el Valor DIAN."""
    a, tol = ctx.arr, ctx.tol
    if "_NIT" not in ctx.df.columns or not dian: return 0
    nits = ctx.df["_NIT"].to_numpy(); fe = pd.to_datetime(ctx.df["_FECHA"], errors="coerce")
    por_nit = defaultdict(list)
    for j in range(len(ctx.df)):
        if j not in ctx.movimientos_asignados and nits[j] and (a["FACT"][j] == "" or a["FACT"][j] not in dian): por_nit[nits[j]].append(j)
    n = 0
    # 6.17.1 · Paso 1: si es la ÚNICA factura de ese NIT en el día y lo libre del NIT en esa fecha (± margen) suma lo mismo
    # (comparado al centavo, con la tolerancia de Reglas), queda match con todos esos movimientos.
    pend = {F: d for F, d in dian.items() if d.get("nit") and abs(float(d.get("valor") or 0)) > CERO and F not in ctx.filas_grupo and F not in ctx.numeros_tc}
    dia = defaultdict(list)
    for F, d in pend.items(): dia[(d["nit"], str(d.get("fecha") or "")[:10])].append(F)
    for (nt, f), Fs in dia.items():
        if len(Fs) != 1 or not f: continue
        F = Fs[0]; w = round(float(pend[F]["valor"]) * (-1 if F in getattr(ctx, "notas", ()) else 1), 2)
        try: f0 = pd.Timestamp(f)
        except Exception: continue
        cands = [j for j in por_nit.get(nt, []) if j not in ctx.movimientos_asignados and pd.notna(fe[j]) and abs((fe[j] - f0).days) <= margen]
        if not cands: continue
        s = round(sum(SIGNO_INGRESO * float(a["V"][j]) for j in cands), 2)
        if abs(s - w) <= tol + 1e-9:
            if F not in ctx.w_factura:
                ctx.w_factura[F] = w; ctx.filas_por_factura[F] = []; ctx.comp_factura[F] = a["COMP"][cands[0]]
            n += bool(_asignar(ctx, cands, F, ETAPA_NIT, "Única factura del NIT en el día%s: suma de %d movimiento(s) = %s" % (" ±%d día(s)" % margen if margen else "", len(cands), f"{s:,.2f}")))
    # 6.17.8 · Paso 1b: la DIAN reporta un solo cliente, pero en libros el ingreso del mismo BATCH y fecha está repartido
    # entre varios terceros. Si el NIT receptor aparece en un BATCH de ese día (± margen) y TODO lo libre de ese BATCH en
    # esa fecha suma el Valor DIAN (y es el único BATCH así), queda match con el BATCH completo.
    por_bt = defaultdict(list)
    for j in range(len(ctx.df)):
        if j not in ctx.movimientos_asignados and a["BATCH"][j] != "" and (a["FACT"][j] == "" or a["FACT"][j] not in dian): por_bt[a["BATCH"][j]].append(j)
    for F, d in dian.items():
        w = float(d.get("valor") or 0) * (-1 if F in getattr(ctx, "notas", ()) else 1)
        if abs(w) <= CERO or not d.get("nit") or F in ctx.filas_grupo or F in ctx.numeros_tc: continue
        try: f0 = pd.Timestamp(d.get("fecha"))
        except Exception: continue
        dia_ok = lambda j: pd.notna(fe[j]) and abs((fe[j] - f0).days) <= margen
        bts = {a["BATCH"][j] for j in por_nit.get(d["nit"], []) if j not in ctx.movimientos_asignados and a["BATCH"][j] != "" and dia_ok(j)}
        sols = []
        for b in bts:
            L = [j for j in por_bt.get(b, []) if j not in ctx.movimientos_asignados and dia_ok(j)]
            if len(L) > 1 and abs(round(sum(SIGNO_INGRESO * float(a["V"][j]) for j in L) - w, 2)) <= tol: sols.append((b, L))
        if len(sols) != 1: continue
        b, L = sols[0]
        if F not in ctx.w_factura:
            ctx.w_factura[F] = w; ctx.filas_por_factura[F] = []; ctx.comp_factura[F] = a["COMP"][L[0]]
        n += bool(_asignar(ctx, L, F, ETAPA_NIT, "NIT del receptor en el BATCH %s del día%s: el BATCH completo (%d movimiento(s), %d tercero(s)) suma el Valor DIAN"
                           % (b, " ±%d día(s)" % margen if margen else "", len(L), len({nits[j] or a["AN8"][j] for j in L}))))
    # Paso 2: un movimiento, un BATCH completo o una combinación que sume el Valor DIAN (sin ambigüedad).
    for F, d in dian.items():
        w = float(d.get("valor") or 0) * (-1 if F in getattr(ctx, "notas", ()) else 1)
        if abs(w) <= CERO or not d.get("nit") or F in ctx.filas_grupo or F in ctx.numeros_tc: continue
        try: f0 = pd.Timestamp(d.get("fecha"))
        except Exception: continue
        cands = [j for j in por_nit.get(d["nit"], []) if j not in ctx.movimientos_asignados and pd.notna(fe[j]) and abs((fe[j] - f0).days) <= margen]
        if not cands: continue
        r = _buscar_subconjunto(ctx, cands, w)
        if not r: continue
        if r["estado"] == "AMBIGUO" and not PERMITIR_MATCH_AMBIGUO:
            ctx.motivos[F].append("Por NIT y fecha: " + r["detalle"]); continue
        if F not in ctx.w_factura:
            ctx.w_factura[F] = w; ctx.filas_por_factura[F] = []; ctx.comp_factura[F] = a["COMP"][r["filas"][0]]
        n += bool(_asignar(ctx, r["filas"], F, ETAPA_NIT, "Mismo NIT y fecha%s: %s" % (" ±%d día(s)" % margen if margen else "", r["metodo"])))
    return n

def cliente_dia(ctx, dian, margen=0):
    """6.17.9 · Mismo cliente (NIT) y día, con varias facturas: en libros la factura no da el valor exacto pero se completa
    con otros movimientos de ese cliente ese día.
      1. Por factura: sus movimientos (por su número) + movimientos sin factura del cliente ese día que completan la
         diferencia (una línea, un BATCH o una combinación, sin ambigüedad); o, si no tiene movimientos con su número,
         movimientos sin factura del cliente que suman su valor.
      2. Lo que quede: todas las facturas de la DIAN del cliente ese día = todos los movimientos de libros del cliente ese
         día → cruzan juntas. Si no cuadra, lo que no se pudo cruzar queda pendiente."""
    a, tol = ctx.arr, ctx.tol
    if "_NIT" not in ctx.df.columns or not dian: return 0
    nits = ctx.df["_NIT"].to_numpy(); fe = pd.to_datetime(ctx.df["_FECHA"], errors="coerce")
    sg = lambda F: -1 if _es_nota(ctx, F) else 1
    por_nit = defaultdict(list)
    for j in range(len(ctx.df)):
        if j not in ctx.movimientos_asignados and nits[j]: por_nit[nits[j]].append(j)
    dias = defaultdict(list)
    for F, d in dian.items():
        if F in ctx.filas_grupo or not d.get("nit") or abs(float(d.get("valor") or 0)) <= CERO: continue
        dias[(d["nit"], str(d.get("fecha") or "")[:10])].append(F)
    def prep(F, j0):
        if F not in ctx.w_factura or abs(ctx.w_factura[F]) <= CERO:
            ctx.w_factura[F] = float(dian[F]["valor"]); ctx.filas_por_factura.setdefault(F, []); ctx.comp_factura[F] = a["COMP"][j0]
    ing = lambda L: SIGNO_INGRESO * float(a["V"][L].sum()) if L else 0.0
    n = 0
    for (nt, fd), Fs in dias.items():
        try: f0 = pd.Timestamp(fd)
        except Exception: continue
        libres = lambda: [j for j in por_nit.get(nt, []) if j not in ctx.movimientos_asignados and pd.notna(fe[j]) and abs((fe[j] - f0).days) <= margen]
        if not libres(): continue
        for F in sorted(Fs, key=lambda F: -abs(float(dian[F]["valor"]))):
            L = libres()
            if not L: break
            w = sg(F) * float(dian[F]["valor"])
            propias = [j for j in L if a["FACT"][j] == F]
            sueltas = [j for j in L if a["FACT"][j] == "" or a["FACT"][j] not in dian]
            falta = round(w - ing(propias), 2)
            if propias and abs(falta) <= tol:
                prep(F, propias[0]); n += bool(_asignar(ctx, propias, F, ETAPA_CLI, "Sus movimientos del día suman el Valor DIAN")); continue
            r = _buscar_subconjunto(ctx, sueltas, falta) if sueltas and abs(falta) > CERO else None
            if r and r["estado"] == "OK":
                filas = propias + r["filas"]; prep(F, filas[0])
                n += bool(_asignar(ctx, filas, F, ETAPA_CLI, ("Factura + " if propias else "") + "%s del mismo cliente y día" % r["metodo"]))
        rest, L = [F for F in Fs if F not in ctx.filas_grupo], libres()
        if len(rest) > 1 and L and abs(round(ing(L) - sum(sg(F) * float(dian[F]["valor"]) for F in rest), 2)) <= tol:
            g = max(rest, key=lambda F: abs(float(dian[F]["valor"])))
            for F in rest: prep(F, L[0])
            ctx.grupo_extra[g] = [F for F in rest if F != g]
            n += bool(_asignar(ctx, L, g, ETAPA_CLI, "Todas las facturas del cliente ese día (%d) = todos sus movimientos (%d)" % (len(rest), len(L))))
    return n

def asignar_facturas(ctx, reglas=None, dian=None, margen=0):
    reglas = set(REGLAS_DEF if reglas is None else reglas); _iniciar_variables(ctx)
    for k, fn in (("directa", coincidencia_directa), ("batch", coincidencia_batch), ("v1", calcular_variable_1), ("tc", calcular_variable_2),
                  ("factor", lambda c: calcular_variable_3(c) + factor_nit_fecha(c, dian, margen)), ("rr", calcular_variable_4), ("noaut", calcular_variable_5),
                  ("nitfecha", lambda c: por_nit_fecha(c, dian, margen)), ("cliente", lambda c: cliente_dia(c, dian, margen)),
                  ("compl", buscar_complementos)):
        if k in reglas: fn(ctx)


def validar_conciliacion(ctx):
    a, tol = ctx.arr, ctx.tol
    filas_res, info = [], {}
    for g, idx in ctx.filas_grupo.items():
        bruto, esperado = _componentes_grupo(ctx, g)
        aux = SIGNO_INGRESO * float(a["V"][idx].sum())
        dif = esperado - aux
        if g in ctx.no_facturado:
            est = "No facturado"
        elif abs(dif) <= tol:
            est = "Facturado"
        else:
            est = "Pendiente de análisis"
        n_ter, n_mov = len({a["AN8"][i] for i in idx}), len(idx)
        extra = []
        if est == "Facturado":
            if n_ter > 1:
                extra.append("Factura conciliada con múltiples terceros")
            elif n_mov > 1:
                extra.append("Factura conciliada con múltiples movimientos")
        if est == "Pendiente de análisis":
            extra.append("Diferencia pendiente de análisis")
        extra += ctx.motivos.get(g, [])
        info[g] = {"estado": est, "dif": dif, "extra": extra}
        if est == "Facturado":
            ctx.facturas_conciliadas.add(g)
        obs = FRASES.get(ctx.etapa_grupo[g], ctx.etapa_grupo[g])
        if any(ctx.etapas[i] != ctx.etapa_grupo[g] for i in idx):
            otras = sorted({ctx.etapas[i] for i in idx if ctx.etapas[i] != ctx.etapa_grupo[g]})
            obs = "Factura identificada por %s; complemento asociado por %s" % (ctx.etapa_grupo[g], ", ".join(otras))
        filas_res.append({
            "No FACTURA": g, "Valor DIAN": bruto, "Factor aplicado": ctx.factor.get(g, 1.0),
            "Valor DIAN esperado": esperado, "Total Valor Auxiliar": aux, "Diferencia": dif, "Estado": est,
            "Cantidad de movimientos": n_mov, "Cantidad de BATCH": len({a["BATCH"][i] for i in idx}),
            "Cantidad de terceros": n_ter, "Variable que identificó": ctx.etapa_grupo[g],
            "Observación": " | ".join([obs] + extra)})
    pendientes_sin_grupo = {}
    for F, idx in ctx.filas_por_factura.items():
        if F in ctx.filas_grupo or all(i in ctx.movimientos_asignados for i in idx):
            continue
        w = ctx.w_factura[F]
        noaut = bool(a["NOAUT"][idx].any())
        if abs(w) <= CERO and not noaut:
            continue
        es_tc = F in ctx.numeros_tc or F in getattr(ctx, "notas", ())
        esperado = -abs(w) * ctx.factor.get(F, 1.0) if es_tc else w * ctx.factor.get(F, 1.0)
        aux = SIGNO_INGRESO * float(a["V"][idx].sum())
        dif = esperado - aux
        motivos = ctx.motivos.get(F, []) or ["Ninguna regla logró conciliarla; diferencia contra los movimientos con el mismo No FACTURA"]
        pendientes_sin_grupo[F] = {"estado": "Pendiente de análisis", "dif": dif,
                                   "extra": ["Diferencia pendiente de análisis"] + motivos}
        filas_res.append({
            "No FACTURA": F, "Valor DIAN": -abs(w) if es_tc else w, "Factor aplicado": ctx.factor.get(F, 1.0),
            "Valor DIAN esperado": esperado, "Total Valor Auxiliar": aux, "Diferencia": dif,
            "Estado": "Pendiente de análisis", "Cantidad de movimientos": len(idx),
            "Cantidad de BATCH": len({a["BATCH"][i] for i in idx}),
            "Cantidad de terceros": len({a["AN8"][i] for i in idx}),
            "Variable que identificó": "Sin identificar",
            "Observación": " | ".join(["Diferencia pendiente de análisis"] + motivos)})
    return {"resumen": filas_res, "info": info, "pendientes_sin_grupo": pendientes_sin_grupo}


def _observacion_fila(ctx, i, g):
    a = ctx.arr
    etapa, eg = ctx.etapas[i], ctx.etapa_grupo[g]
    if etapa == eg:
        base = FRASES.get(etapa, etapa)
    elif etapa.startswith(ETAPA_COMPL):
        base = "%s; %s" % (FRASES.get(eg, "Factura identificada por " + eg), etapa)
    else:
        base = "Factura identificada por %s; complemento asociado por %s" % (eg, etapa)
    f_in = a["FACT"][i]
    if f_in != g:
        if f_in and ctx.tc_original.get(f_in) == g:
            base += " | TC %s asociada a la factura original %s" % (f_in, g)
        else:
            batches = {a["BATCH"][j] for j in ctx.filas_por_factura.get(g, [])}
            base += " | " + ("Complemento identificado por BATCH diferente" if a["BATCH"][i] not in batches
                             else "Complemento asociado por coincidencia de factura")
    return base


def detalle_movimientos(ctx, val):
    """Por movimiento (posición): factura final, estado, diferencia, etapa y observación (como DETALLE_CONCILIACION)."""
    a = ctx.arr
    out = []
    for i in range(len(ctx.df)):
        g = ctx.movimientos_asignados.get(i)
        ing = SIGNO_INGRESO * a["V"][i]
        if g is not None:
            inf = val["info"][g]
            o = _observacion_fila(ctx, i, g)
            if inf["estado"] == "Facturado" and inf["extra"]:
                o += " | " + " | ".join(inf["extra"])
            elif inf["estado"] == "No facturado":
                o += " | Factura no llegó a la DIAN y fue compensada"
            elif inf["estado"] == "Pendiente de análisis":
                o += " | " + " | ".join(inf["extra"])
            out.append((g, inf["estado"], inf["dif"], ctx.etapas[i], o))
            continue
        F = a["FACT"][i]
        if F in val["info"]:
            out.append((F, "Pendiente de análisis", -ing, "",
                        "Movimiento con el No FACTURA %s que no pudo asociarse a la factura (exceso o diferencia por revisar)" % F))
        elif F in val["pendientes_sin_grupo"]:
            p = val["pendientes_sin_grupo"][F]
            out.append((F, "Pendiente de análisis", p["dif"], "", " | ".join(p["extra"])))
        elif F == "":
            out.append(("", "No facturado", -ing, "", "Sin factura DIAN"))
        else:
            out.append((F, "No facturado", -ing, "", "Sin factura DIAN (el No FACTURA no tiene valor en DIAN)"))
    return out


def ejecutar(df_raw, tol=1.0, especial=None, manuales=None, valores_dian=None, reglas=None, dian=None, margen=0, notas=None, factor_manual=None,
             previos=None, factor_previo=None, extra_previo=None, no_transmitidas=None):
    """Corre la cascada sobre la base de trabajo de UNA compañía.
    especial = (compania, factor, docs) o None · manuales = {posición: factura} (cruces manuales, se asignan primero)
    valores_dian = {factura: Total - IVA} para las facturas de cruces manuales que no tienen movimientos con su número.
    Devuelve (ctx, val, detalle_por_movimiento)."""
    global TOLERANCIA, COMPANIA_ESPECIAL, FACTOR_COMPANIA_ESPECIAL, DOCS_REGLA_ESPECIAL
    TOLERANCIA = tol
    if especial:
        COMPANIA_ESPECIAL, FACTOR_COMPANIA_ESPECIAL, DOCS_REGLA_ESPECIAL = especial[0], especial[1], tuple(especial[2])
    else:
        COMPANIA_ESPECIAL = "__ninguna__"
    df = validar_columnas(df_raw)
    ctx = preparar_datos(df, tol)
    ctx.notas = set(notas or ())            # 6.17.2: notas crédito según el Informe DIAN (restan, como las TC)
    ctx.grupo_extra = {}                    # 6.17.7: facturas que cruzan junto con otra (mismo NIT y día, compañía con factor)
    por_f = defaultdict(list)
    for i, F in (manuales or {}).items():
        por_f[F].append(i)
    for F, idx in por_f.items():
        if F not in ctx.w_factura:          # factura de la DIAN sin movimientos con su número: se trae su valor
            ctx.w_factura[F] = float((valores_dian or {}).get(F, 0.0)); ctx.filas_por_factura[F] = []
            ctx.comp_factura[F] = ctx.arr["COMP"][idx[0]]
        if (factor_manual or {}).get(F): ctx.factor[F] = float(factor_manual[F])       # 6.17.9: match manual al 45 %
        _asignar(ctx, idx, F, ETAPA_MANUAL, "Cruce manual" + (" al %g%%" % (float(factor_manual[F]) * 100) if (factor_manual or {}).get(F) else ""))
        if F in (no_transmitidas or ()): ctx.no_facturado.add(F)      # 6.17.63: no transmitida: queda compensada, como el uso no autorizado
        else: ctx.no_facturado.discard(F)
    # 6.17.13 · Los cruces que el Conciliador ya había propuesto se conservan (como en Bancos: solo «Quitar propuestas» los
    # borra). Ejecutar de nuevo, con una o con varias condiciones, solo propone sobre lo que sigue pendiente.
    por_p, meta = defaultdict(list), {}
    for i, (F, et, nf) in (previos or {}).items():
        if i in ctx.movimientos_asignados or i >= len(ctx.df): continue
        por_p[F].append(i); meta[F] = (et, nf)
    for F, idx in por_p.items():
        if F not in ctx.w_factura:
            ctx.w_factura[F] = float((valores_dian or {}).get(F, 0.0)); ctx.filas_por_factura[F] = []
            ctx.comp_factura[F] = ctx.arr["COMP"][idx[0]]
        if (factor_previo or {}).get(F): ctx.factor[F] = float(factor_previo[F])
        _asignar(ctx, idx, F, meta[F][0], "Propuesta de una ejecución anterior")
        if meta[F][1]: ctx.no_facturado.add(F)
    for g, ex in (extra_previo or {}).items():
        if g not in ctx.filas_grupo: continue
        for F2 in ex:
            if F2 not in ctx.w_factura:
                ctx.w_factura[F2] = float((valores_dian or {}).get(F2, 0.0)); ctx.filas_por_factura[F2] = []; ctx.comp_factura[F2] = ctx.comp_factura.get(g, "")
            if (factor_previo or {}).get(F2): ctx.factor[F2] = float(factor_previo[F2])
        ctx.grupo_extra[g] = list(ex)
    if "NIT" in df.columns: ctx.df["_NIT"] = _txt(df["NIT"]).to_numpy()
    asignar_facturas(ctx, reglas, dian, margen)
    val = validar_conciliacion(ctx)
    return ctx, val, detalle_movimientos(ctx, val)
