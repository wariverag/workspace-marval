"""Generadores de reportes Excel del módulo DIAN (xlsxwriter)."""
import datetime
import io
import os
import time
from typing import Tuple

from modulos.dian import cargas as crg
from modulos.dian import catalogos as cat
from modulos.dian import consultas as q
from modulos.dian import dominio as dom

BASE = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
GNF_CAB = [
    "ID", "Compañía", "Cód. compañía", "Libro", "Fecha", "AN8", "Tercero", "Tipo doc", "Documento",
    "Batch", "Cuenta", "Nombre de la cuenta", "Observación auxiliar", "Saldo", "Área", "Usuario", "Concepto", "Observación",
]


def excel_carga(cid, q_txt: str = "") -> Tuple[str, bytes]:
    import xlsxwriter
    cat.iniciar()
    k, C, L = crg.filas_todas(cid, q_txt)
    b = io.BytesIO()
    wb = xlsxwriter.Workbook(b, {"in_memory": True})
    ws = wb.add_worksheet("Importado")
    h = wb.add_format({"bold": True, "bg_color": "#0A2A5E", "font_color": "#FFFFFF"})
    nf = wb.add_format({"num_format": "#,##0.00"})
    ws.write_row(0, 0, [t for _, t in C], h)
    for i, f in enumerate(L, 1):
        for j, (x, _) in enumerate(C):
            v = f.get(x)
            if x in crg.NUM_COLS and isinstance(v, (int, float)):
                ws.write_number(i, j, v, nf)
            elif v is None:
                ws.write_blank(i, j, None)
            else:
                ws.write(i, j, v if isinstance(v, (int, float)) else str(v))
    ws.set_column(0, len(C) - 1, 16)
    ws.freeze_panes(1, 0)
    ws.autofilter(0, 0, len(L), len(C) - 1)
    wb.close()
    return f"Ingresos_vs_DIAN_{k['tipo']}_carga_{cid}.xlsx", b.getvalue()


def excel(tipo: str, mes: str = "", compania: str = "", area: str = "") -> Tuple[str, bytes]:
    import xlsxwriter
    T = q.reporte(tipo, mes, compania, area)
    L = T["filas"]
    b = io.BytesIO()
    wb = xlsxwriter.Workbook(b, {"in_memory": True})
    h = wb.add_format({"bold": True, "bg_color": "#0A2A5E", "font_color": "#FFFFFF"})
    n = wb.add_format({"num_format": "#,##0"})
    pc = wb.add_format({"num_format": "0.0%"})
    g = lambda x: (x.get("gestion") or {}).get("texto", "")
    hoja, cab, fn = {
        "facturas": (
            "Facturas por analizar",
            ["NIT / Compañía", "Nombre matriz", "Factura", "Fecha", "NIT receptor", "Receptor", "Valor DIAN", "Libros", "Diferencia", "Estado", "Regla", "Área", "Usuario", "Proveedor", "Observación", "Última gestión"],
            lambda x: [x["compania"], x["nombre_compania"], x["factura"], x["fecha"], x["nit"], x["receptor"], x["valor_dian"], x["libros"], x["diferencia"], x["estado"], x["etapa"], x["area"], x["usuario"], x["proveedor"], x["observacion"], g(x)],
        ),
        "sin": (
            "Ingresos sin factura",
            ["NIT / Compañía", "Nombre matriz", "Código compañía", "Fecha", "AN8", "Tercero", "Tipo doc", "Documento", "Batch", "Cuenta", "Proyecto", "Usuario", "Área", "Débito", "Crédito", "Ingreso (para conciliar)", "Observación", "Última gestión"],
            lambda x: [x["compania"], x["nombre_compania"], x.get("codigo", ""), x["fecha"], x["an8"], x["descripcion_an8"], x["tipo_documento"], x["documento"], x["batch"], x["cuenta_contable"], x["proyecto"], x["usuario"], x["area"], x.get("debito"), x.get("credito"), x["ingreso"], x["observacion"], g(x)],
        ),
        "prov": (
            "Proveedor vs DIAN",
            ["Estado", "Compañía", "Nombre", "Factura", "Fecha", "Cliente", "Total DIAN", "Total proveedor", "Descripción DIAN"],
            lambda x: [x["estado"], x["compania"], x["nombre_compania"], x["factura"], x["fecha"], x["cliente"], x["total_dian"], x["total_proveedor"], x["descripcion_dian"]],
        ),
        "resumen": (
            "Resumen por compañía y mes",
            ["Mes", "NIT / Compañía", "Nombre matriz", "Facturas DIAN", "Valor DIAN", "Conciliado", "% conciliado", "Por analizar", "Diferencia", "Sin libros", "Ingresos sin factura", "Valor sin factura"],
            lambda x: [x["mes"], x["compania"], x["nombre_compania"], x["facturas"], x["valor_dian"], x["facturado"], x["avance"], x["pendientes"], x["valor_pend"], x["sin_libros"], x["sin_factura"], x["valor_sin"]],
        ),
    }[tipo]
    ws = wb.add_worksheet(hoja)
    ws.write_row(0, 0, cab, h)
    for i, x in enumerate(L, 1):
        for j, v in enumerate(fn(x)):
            if v is None:
                ws.write_blank(i, j, None)
            elif isinstance(v, (int, float)) and not isinstance(v, bool):
                ws.write_number(i, j, v, pc if cab[j].startswith("%") else n)
            else:
                ws.write(i, j, v)
    ws.set_column(0, len(cab) - 1, 16)
    ws.freeze_panes(1, 0)
    ws.autofilter(0, 0, len(L), len(cab) - 1)
    wb.close()
    return f"Ingresos_vs_DIAN_{hoja.replace(' ', '_')}_{mes or 'todo'}.xlsx", b.getvalue()


def gnf_excel(mes: str = "*", compania: str = "", area: str = "") -> Tuple[str, bytes]:
    import xlsxwriter
    T = q.gestion_nf(mes, compania, area)
    b = io.BytesIO()
    wb = xlsxwriter.Workbook(b, {"in_memory": True})
    h = wb.add_format({"bold": True, "bg_color": "#0A2A5E", "font_color": "#FFFFFF", "border": 1})
    e = wb.add_format({"bold": True, "bg_color": "#E8F1FB", "border": 1})
    n = wb.add_format({"num_format": "#,##0.00"})
    d = wb.add_format({"num_format": "dd/mm/yyyy"})
    gris = wb.add_format({"font_color": "#667085"})
    ws = wb.add_worksheet("No facturados")
    ws.write_row(0, 0, GNF_CAB, h)
    for j in (16, 17):
        ws.write(0, j, GNF_CAB[j], e)
    for i, x in enumerate(T["filas"], 1):
        ws.write_number(i, 0, x["id"], gris)
        ws.write_row(i, 1, [x["nombre_compania"] or x["compania"], x["codigo"] or "", x["libro"] or ""])
        try:
            ws.write_datetime(i, 4, datetime.datetime.strptime((x["fecha"] or "")[:10], "%Y-%m-%d"), d)
        except ValueError:
            ws.write(i, 4, x["fecha"] or "")
        ws.write_row(i, 5, [x["an8"] or "", x["descripcion_an8"] or "", x["tipo_documento"] or "", x["documento"] or "", x["batch"] or "", x["cuenta_contable"] or "", x["descripcion_cuenta"] or "", x["descripcion_batch"] or ""])
        ws.write_number(i, 13, round(x["ingreso"] or 0, 2), n)
        ws.write_row(i, 14, [x["area"] or "SIN ÁREA", x["usuario"] or "", x["concepto"], x["observacion"]])
    m = max(len(T["filas"]), 1)
    if T["conceptos"]:
        wl = wb.add_worksheet("Conceptos")
        wl.write(0, 0, "Concepto", h)
        for i, k in enumerate(T["conceptos"], 1):
            wl.write(i, 0, k)
        wl.hide()
        ws.data_validation(1, 16, m + 500, 16, {"validate": "list", "source": f"=Conceptos!$A$2:$A${len(T['conceptos']) + 1}"})
    for j, w in enumerate([8, 26, 10, 6, 11, 10, 30, 8, 12, 10, 14, 28, 30, 16, 16, 12, 28, 40]):
        ws.set_column(j, j, w)
    ws.freeze_panes(1, 2)
    ws.autofilter(0, 0, m, len(GNF_CAB) - 1)
    wb.close()
    return f"Gestion_No_facturados_{'todos' if T['mes'] == '*' else T['mes']}.xlsx", b.getvalue()


def balance_excel(**kw) -> Tuple[str, bytes]:
    import xlsxwriter
    B = q.balance_prueba(**kw)
    F = B["filtros"]
    b = io.BytesIO()
    wb = xlsxwriter.Workbook(b, {"in_memory": True})
    tit = wb.add_format({"bold": True, "font_size": 14, "font_color": "#0A2A5E"})
    nota = wb.add_format({"font_color": "#667085", "font_size": 9})
    h = wb.add_format({"bold": True, "bg_color": "#0A2A5E", "font_color": "#FFFFFF", "border": 1})
    fmt = {}
    for nv in dom.NIVELES_BAL:
        neg = nv in ("Clase", "Grupo", "Cuenta", "Subcuenta")
        ind = dom.NIVELES_BAL.index(nv)
        fmt[nv] = (wb.add_format({"bold": neg, "indent": ind}), wb.add_format({"bold": neg, "num_format": "#,##0.00;[Red]-#,##0.00"}), wb.add_format({"bold": neg}))
    tf = wb.add_format({"bold": True, "top": 1, "num_format": "#,##0.00;[Red]-#,##0.00"})
    tfl = wb.add_format({"bold": True, "top": 1})
    ws = wb.add_worksheet("Balance de prueba")
    ws.write(0, 0, "Balance de prueba de ingresos", tit)
    ws.write(1, 0, f"Fechas: {F['fecha_desde'] or 'inicio'} a {F['fecha_hasta'] or 'último cargado'} · Niveles: {F['nivel_desde']} a {F['nivel_hasta']}", nota)
    cab = ["Libro", "Nivel", "Cuenta", "Tercero", "Descripción", "Saldo anterior", "Débito", "Crédito", "Saldo final"]
    ws.write_row(4, 0, cab, h)
    r = 5
    for x in B["filas"]:
        t, nm, b_ = fmt[x["nivel"]]
        ws.write(r, 0, x["libro"], b_)
        ws.write(r, 1, x["nivel"], b_)
        ws.write(r, 2, x["cuenta"], t)
        ws.write(r, 3, x["tercero"], b_)
        ws.write(r, 4, x["descripcion"], b_)
        for j, k in enumerate(("anterior", "debito", "credito", "final"), 5):
            ws.write_number(r, j, x[k], nm)
        r += 1
    T = B["total"]
    ws.write(r, 0, "Total general", tfl)
    for j in range(1, 5):
        ws.write_blank(r, j, None, tfl)
    for j, k in enumerate(("anterior", "debito", "credito", "final"), 5):
        ws.write_number(r, j, T[k], tf)
    ws.set_column(0, 1, 11)
    ws.set_column(2, 2, 20)
    ws.set_column(3, 3, 14)
    ws.set_column(4, 4, 42)
    ws.set_column(5, 8, 18)
    ws.freeze_panes(5, 0)
    ws.autofilter(4, 0, max(5, r - 1), len(cab) - 1)
    wb.close()
    return f"Balance_de_prueba_ingresos_{F['fecha_desde'] or 'inicio'}_{F['fecha_hasta'] or 'fin'}.xlsx".replace("-", ""), b.getvalue()


def conciliacion_fe_excel(**kw) -> Tuple[str, bytes]:
    import xlsxwriter
    D = q.conciliacion_fe(**kw)
    b = io.BytesIO()
    wb = xlsxwriter.Workbook(b, {"in_memory": True})
    ws = wb.add_worksheet("1. Conciliacion")
    ws.hide_gridlines(2)
    nav, azul, gris = "#0A2A5E", "#1E6FD9", "#667085"
    t1 = wb.add_format({"bold": True, "font_size": 14, "font_color": nav})
    nt = wb.add_format({"font_size": 9, "font_color": gris})
    lb = wb.add_format({"bold": True, "font_color": nav})
    vl = wb.add_format({"font_color": "#101828"})
    ttl = wb.add_format({"bold": True, "font_size": 12, "font_color": "#FFFFFF", "bg_color": nav, "align": "center", "valign": "vcenter"})
    gh = lambda bg: wb.add_format({"bold": True, "font_color": "#FFFFFF", "bg_color": bg, "align": "center", "valign": "vcenter", "text_wrap": True, "border": 1, "border_color": "#FFFFFF"})
    h = wb.add_format({"bold": True, "font_color": nav, "bg_color": "#EAF2FF", "align": "center", "valign": "vcenter", "text_wrap": True, "border": 1, "border_color": "#D0D5DD"})
    tx = wb.add_format({"border": 1, "border_color": "#EAECF0"})
    mo = wb.add_format({"num_format": "#,##0;[Red]-#,##0", "border": 1, "border_color": "#EAECF0"})
    mo2 = wb.add_format({"num_format": "#,##0;[Red]-#,##0", "border": 1, "border_color": "#EAECF0", "bold": True, "bg_color": "#F4F8FF"})
    tt = wb.add_format({"bold": True, "num_format": "#,##0;[Red]-#,##0", "top": 2, "top_color": nav, "bg_color": "#EAF2FF"})
    ttx = wb.add_format({"bold": True, "top": 2, "top_color": nav, "bg_color": "#EAF2FF"})

    lg = os.path.join(BASE, "static", "logo_claro.png")
    if os.path.exists(lg):
        ws.insert_image("B1", lg, {"x_scale": 0.55, "y_scale": 0.55, "x_offset": 2, "y_offset": 4})
    ws.write("F2", "Informe de ingresos · Conciliación contable vs facturación electrónica", t1)
    r = 5
    for k, t in dom.NOTAS_FE:
        ws.write(r, 1, f"{k}  {t}", nt)
        r += 1
    r += 1
    per = f"{dom.FD_TXT(D['fecha_desde']) if D['fecha_desde'] else 'inicio de lo cargado'} a {dom.FD_TXT(D['fecha_hasta']) if D['fecha_hasta'] else 'último día cargado'}"
    for k, v in (("Fecha elaboración:", time.strftime("%d/%m/%Y")), ("NIT compañía facturadora:", D["nit"] or "—"), ("Nombre compañía facturadora:", D["nombre"] or "—"), ("Periodo conciliado:", per), ("Libro:", D["libro"] or "Todos")):
        ws.write(r, 1, k, lb)
        ws.write(r, 5, v, vl)
        r += 1
    r += 2
    ws.merge_range(r, 1, r, 22, "CONCILIACIÓN CONTABLE VS FACTURACIÓN ELECTRÓNICA", ttl)
    r += 1
    ws.merge_range(r, 1, r, 12, "Ingresos contables-NIIF (1*)", gh(nav))
    ws.merge_range(r, 13, r, 15, "Ajustes fiscales (2*)", gh(azul))
    for j, t in ((16, "Ingreso fiscal (3*)"), (17, "Menos ingresos no facturables (4*)"), (18, "Más/menos ajustes y reclasificaciones (5*)"), (19, "Ingresos susceptibles de facturación (6*)"), (20, "Ingresos facturados electrónicamente (7*)"), (21, "Diferencia (8*)"), (22, "Observación")):
        ws.write(r, j, t, gh(nav if j in (16, 19) else azul if j in (17, 18, 20) else "#B42318" if j == 21 else gris))
    ws.set_row(r, 42)
    r += 1
    cab = ["# Compañía", "Cuenta (4-28)", "Ni", "Tip", "Cuenta", "Tercero", "Descripción", "Productivo", "S. anterior", "Débito", "Crédito", "Saldo contable", "Disminución", "Aumento", "Neto", "Valor", "Valor", "Valor", "Valor", "Valor", "Valor", ""]
    ws.write_row(r, 1, cab, h)
    r += 1
    r0 = r
    for x in D["filas"]:
        e = r + 1
        ws.write(r, 1, x["compania"], tx)
        ws.write(r, 2, x["grupo"], tx)
        ws.write(r, 3, x["ni"], tx)
        ws.write(r, 4, x["tip"], tx)
        ws.write(r, 5, x["cuenta"], tx)
        ws.write(r, 6, x["tercero"], tx)
        ws.write(r, 7, x["descripcion"], tx)
        ws.write(r, 8, x["productivo"], tx)
        for j, k in ((9, "anterior"), (10, "debito"), (11, "credito")):
            ws.write_number(r, j, x[k], mo)
        ws.write_formula(r, 12, f"=J{e}+K{e}-L{e}", mo, x["saldo"])
        ws.write_number(r, 13, x["disminucion"], mo)
        ws.write_number(r, 14, x["aumento"], mo)
        ws.write_formula(r, 15, f"=O{e}-N{e}", mo, x["neto"])
        ws.write_formula(r, 16, f"=M{e}+P{e}", mo2, x["fiscal"])
        ws.write_number(r, 17, x["no_facturable"], mo)
        ws.write_number(r, 18, x["ajuste"], mo)
        ws.write_formula(r, 19, f"=Q{e}-R{e}+S{e}", mo2, x["susceptible"])
        ws.write_number(r, 20, x["facturado"], mo)
        ws.write_formula(r, 21, f"=U{e}-T{e}", mo2, x["diferencia"])
        ws.write(r, 22, x["observacion"], tx)
        r += 1
    ws.write(r, 7, "Totales", ttx)
    for j in range(1, 9):
        if j != 7:
            ws.write_blank(r, j, None, ttx)
    for j in range(12, 22):
        col = xlsxwriter.utility.xl_col_to_name(j)
        ws.write_formula(r, j, f"=SUM({col}{r0 + 1}:{col}{r})" if r > r0 else "=0", tt, D["total"][["saldo", "disminucion", "aumento", "neto", "fiscal", "no_facturable", "ajuste", "susceptible", "facturado", "diferencia"][j - 12]])
    for j in (9, 10, 11):
        col = xlsxwriter.utility.xl_col_to_name(j)
        ws.write_formula(r, j, f"=SUM({col}{r0 + 1}:{col}{r})" if r > r0 else "=0", tt, D["total"][["anterior", "debito", "credito"][j - 9]])
    ws.write_blank(r, 22, None, ttx)
    w2 = wb.add_worksheet("Tratamiento fiscal")
    w2.write_row(0, 0, ["Cuenta (prefijo)", "Compañía", "Descripción", "% ajuste fiscal (disminución)", "No facturable"], h)
    for i, x in enumerate(cat.fiscal()["fiscal"], 1):
        w2.write_row(i, 0, [x["prefijo"], x["compania"], x["descripcion"], x["pct_ajuste"], dom.NOFACT_TXT.get(x["no_facturable"], "")])
    wb.close()
    return f"Conciliacion_contable_vs_FE_{D['unidad'] or 'todas'}_{(D['fecha_desde'] or 'inicio').replace('-', '')}_{(D['fecha_hasta'] or 'fin').replace('-', '')}.xlsx", b.getvalue()
