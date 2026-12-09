"""Utilidades para leer Excel / CSV: encabezados sin tildes, texto, números, fechas y hojas."""
import re, datetime, unicodedata

def _sin_tildes(s): return "".join(ch for ch in unicodedata.normalize("NFD", str(s or "")) if unicodedata.category(ch) != "Mn")
def _cab(s): return re.sub(r"[^A-Z0-9]", "", _sin_tildes(s).upper())
def _llv(s): return re.sub(r"\s+", " ", _sin_tildes(s).strip()).upper()
def _dig(s): return re.sub(r"\D", "", str(s or ""))

def _txt(v):
    if v is None: return ""
    if isinstance(v, float) and v.is_integer(): v = int(v)
    s = re.sub(r"\s+", " ", str(v)).strip()
    return "" if s.lower() in ("nan", "none") else s

def _id(v):
    """AN8 / HC / hoja como texto sin «.0» ni ceros a la izquierda."""
    s = _txt(v)
    s = re.sub(r"\.0+$", "", s)
    return s.lstrip("0") or s if s.isdigit() else s

def num(v):
    if v is None or v == "": return 0.0
    if isinstance(v, (int, float)): return float(v)
    t = str(v).strip().replace("$", "").replace(" ", "").replace(" ", "").replace('="', "").replace('"', "")
    neg = (t.startswith("(") and t.endswith(")")) or t.endswith("-")
    t = t.strip("()").rstrip("-")
    if not t or t == "-": return 0.0
    if "," in t and "." in t: t = t.replace(".", "").replace(",", ".") if t.rfind(",") > t.rfind(".") else t.replace(",", "")
    elif "," in t: t = t.replace(",", ".") if re.search(r",\d{1,2}$", t) else t.replace(",", "")
    elif t.count(".") > 1: t = t.replace(".", "")
    try: x = float(t)
    except ValueError: return 0.0
    return -x if neg else x

def fecha(v):
    if v in (None, ""): return None
    if isinstance(v, datetime.datetime): return v.date()
    if isinstance(v, datetime.date): return v
    if isinstance(v, (int, float)):
        if v > 1e7: return None
        return datetime.date(1899, 12, 30) + datetime.timedelta(days=int(v))
    s = str(v).strip()[:10]
    for fm in ("%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y", "%Y/%m/%d", "%m/%d/%Y", "%d/%m/%y"):
        try: return datetime.datetime.strptime(s, fm).date()
        except ValueError: pass
    return None

def _iter_hojas(archivo, nombre):
    """Itera (nombre_hoja, iterador_filas) sin materializar toda la hoja en memoria."""
    n = (nombre or "").lower()
    if n.endswith((".xlsx", ".xlsm", ".xls")):
        wb, es_cal = None, False
        try:
            from python_calamine import CalamineWorkbook
            wb = CalamineWorkbook.from_filelike(archivo)
            es_cal = True
        except Exception:
            if wb is not None:
                try: wb.close()
                except Exception: pass
            from openpyxl import load_workbook
            archivo.seek(0)
            wb = load_workbook(archivo, read_only=True, data_only=True)
        try:
            if es_cal:
                for h in wb.sheet_names:
                    yield h, wb.get_sheet_by_name(h).iter_rows()
            else:
                for ws in wb.worksheets:
                    yield ws.title, ws.iter_rows(values_only=True)
        finally:
            try: wb.close()
            except Exception: pass
        return
    raw = archivo.read()
    try: txt = raw.decode("utf-8-sig")
    except UnicodeDecodeError: txt = raw.decode("latin-1")
    del raw
    muestra = []
    for l in txt.splitlines():
        if l.strip():
            muestra.append(l)
            if len(muestra) >= 5:
                break
    sep = max((";", "\t", ","), key=lambda s: sum(l.count(s) for l in muestra)) if muestra else ";"
    yield "CSV", (l.split(sep) for l in txt.splitlines() if l.strip())

def _hojas(archivo, nombre):
    """[(nombre_hoja, filas)] de un Excel (calamine o openpyxl) o de un CSV / TXT (; , tab, latin-1 si no es UTF-8)."""
    return [(h, [list(r) for r in filas]) for h, filas in _iter_hojas(archivo, nombre)]
