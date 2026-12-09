"""Cliente liviano de Zoho Catalyst (Auth, Data Store ligero, Stratus y Cache) + modo local offline.

Diseñado como núcleo reutilizable para todos los módulos del WorkSpace Lakehouse:
- Aislamiento estricto del estado del SDK por hilo (evita fugas de credenciales en Waitress).
- Semáforo global de concurrencia + reintento con backoff ante 429/5xx en Data Store y ZCQL.
- Soporte dual: MARVAL_LAKEHOUSE_MODE=catalyst (nube) o local (almacén JSON local para pruebas/$0).
"""
import contextlib
import csv
import gzip
import io
import json
import math
import os
import random
import threading
import time
import uuid
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Optional, Tuple

from flask import g, has_request_context, request

try:
    import zcatalyst_sdk
except ImportError:  # pragma: no cover
    zcatalyst_sdk = None

_THREAD_LOCAL = threading.local()

# ------------------------------------------------------------------ Instrumentación [PERF]
_PERF_LOCK = threading.Lock()
_PERF_STATS: Dict[str, List[float]] = {}


def perf_enabled() -> bool:
    return os.environ.get("MARVAL_PERF", "").strip().lower() in ("1", "true", "si")


def perf_add(kind: str, ms: float) -> None:
    with _PERF_LOCK:
        st = _PERF_STATS.get(kind)
        if st is None:
            _PERF_STATS[kind] = [1, float(ms)]
        else:
            st[0] += 1
            st[1] += float(ms)


def perf_snapshot() -> Dict[str, Tuple[int, float]]:
    with _PERF_LOCK:
        return {k: (int(v[0]), float(v[1])) for k, v in _PERF_STATS.items()}


def perf_diff(before: Dict[str, Tuple[int, float]], after: Dict[str, Tuple[int, float]]) -> Dict[str, Tuple[int, float]]:
    out: Dict[str, Tuple[int, float]] = {}
    for k, (c1, m1) in after.items():
        c0, m0 = before.get(k, (0, 0.0))
        if c1 > c0:
            out[k] = (c1 - c0, round(m1 - m0, 1))
    return out


def rss_mb() -> float:
    try:
        with open("/proc/self/status", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return round(int(line.split()[1]) / 1024.0, 1)
    except Exception:
        pass
    try:
        import resource
        return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1)
    except Exception:
        pass
    if os.name == "nt":
        try:
            import ctypes
            from ctypes import wintypes

            class _PROCESS_MEMORY_COUNTERS(ctypes.Structure):
                _fields_ = [
                    ("cb", wintypes.DWORD),
                    ("PageFaultCount", wintypes.DWORD),
                    ("PeakWorkingSetSize", ctypes.c_size_t),
                    ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t),
                    ("PeakPagefileUsage", ctypes.c_size_t),
                ]

            pmc = _PROCESS_MEMORY_COUNTERS()
            pmc.cb = ctypes.sizeof(pmc)
            kernel32 = ctypes.windll.kernel32
            kernel32.GetCurrentProcess.restype = wintypes.HANDLE
            psapi = ctypes.windll.psapi
            psapi.GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD]
            psapi.GetProcessMemoryInfo.restype = wintypes.BOOL
            hproc = kernel32.GetCurrentProcess()
            if psapi.GetProcessMemoryInfo(hproc, ctypes.byref(pmc), pmc.cb):
                return round(pmc.WorkingSetSize / 1048576.0, 1)
        except Exception:
            pass
    return 0.0


def _perf(kind: str):
    def deco(fn):
        def wrapper(*args, **kwargs):
            t0 = time.perf_counter()
            try:
                return fn(*args, **kwargs)
            finally:
                perf_add(kind, (time.perf_counter() - t0) * 1000.0)
        wrapper.__name__ = fn.__name__
        return wrapper
    return deco


# ------------------------------------------------------------------ Modo & configuración
def is_catalyst_mode() -> bool:
    mode = os.environ.get("MARVAL_LAKEHOUSE_MODE", "catalyst").strip().lower()
    return mode == "catalyst"


def is_catalyst_backend() -> bool:
    """Alias usado por config/auth.py para determinar si la autenticación corre sobre Catalyst."""
    return is_catalyst_mode()


def stratus_bucket_name() -> str:
    return os.environ.get("MARVAL_STRATUS_BUCKET", "dian-archivos-dev").strip()


def cache_segment_name() -> str:
    return os.environ.get("MARVAL_CACHE_SEGMENT", "dian_cache").strip()


def lakehouse_prefix() -> str:
    return os.environ.get("MARVAL_LAKEHOUSE_PREFIX", "lakehouse").strip().strip("/") or "lakehouse"


# ------------------------------------------------------------------ Almacén local (modo offline / tests)
class _LocalStore:
    """Simulador thread-safe en disco/memoria de Data Store + Cache para MARVAL_LAKEHOUSE_MODE=local."""

    def __init__(self, base_dir: str):
        self.base_dir = base_dir
        self.ds_path = os.path.join(base_dir, "_local_datastore.json")
        self.lock = threading.RLock()
        self.tables: Dict[str, List[Dict[str, Any]]] = {}
        self.cache: Dict[str, Tuple[str, float]] = {}
        self.seq = 1000
        self._load()

    def _load(self):
        os.makedirs(self.base_dir, exist_ok=True)
        if os.path.isfile(self.ds_path):
            try:
                with open(self.ds_path, "r", encoding="utf-8") as f:
                    data = json.load(f)
                self.tables = data.get("tables") or {}
                self.seq = int(data.get("seq") or 1000)
            except Exception:
                self.tables = {}

    def _save(self):
        os.makedirs(self.base_dir, exist_ok=True)
        tmp = self.ds_path + f".{uuid.uuid4().hex[:6]}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"seq": self.seq, "tables": self.tables}, f, ensure_ascii=False)
        os.replace(tmp, self.ds_path)

    def next_rowid(self) -> str:
        self.seq += 1
        return str(self.seq)

    def table_rows(self, name: str) -> List[Dict[str, Any]]:
        return self.tables.setdefault(name, [])


_LOCAL_STORE_LOCK = threading.Lock()
_LOCAL_STORE: Optional[_LocalStore] = None
_LOCAL_STORE_DIR: str = ""


def _local_store() -> _LocalStore:
    global _LOCAL_STORE, _LOCAL_STORE_DIR
    d = os.environ.get("MARVAL_LOCAL_DATA_DIR") or os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "datos", "lakehouse_local"
    )
    with _LOCAL_STORE_LOCK:
        if _LOCAL_STORE is None or _LOCAL_STORE_DIR != d:
            _LOCAL_STORE = _LocalStore(d)
            _LOCAL_STORE_DIR = d
        return _LOCAL_STORE


def reset_local_store() -> None:
    global _LOCAL_STORE, _LOCAL_STORE_DIR
    with _LOCAL_STORE_LOCK:
        _LOCAL_STORE = None
        _LOCAL_STORE_DIR = ""


# ------------------------------------------------------------------ SDK Catalyst thread-safe
def reset_sdk_thread_state() -> None:
    """Limpia el almacenamiento thread-local del SDK Catalyst antes de atender una petición o hilo."""
    if zcatalyst_sdk is None:
        return
    try:
        from zcatalyst_sdk import _zc_local
        _zc_local.__dict__.clear()
    except Exception:
        pass
    if hasattr(_THREAD_LOCAL, "headers_snapshot"):
        delattr(_THREAD_LOCAL, "headers_snapshot")


def capture_request_headers() -> Optional[Dict[str, str]]:
    if has_request_context():
        return {k: v for k, v in request.headers.items()}
    return getattr(_THREAD_LOCAL, "headers_snapshot", None)


def ensure_thread_app(headers_snapshot: Optional[Dict[str, str]] = None) -> None:
    if not headers_snapshot or not is_catalyst_mode() or zcatalyst_sdk is None:
        return
    reset_sdk_thread_state()
    _THREAD_LOCAL.headers_snapshot = headers_snapshot
    has_hdr = any(k.lower().startswith("x-zc-") for k in headers_snapshot.keys())
    if has_hdr or os.environ.get("CATALYST_OPTIONS"):
        zcatalyst_sdk.initialize(req=SimpleNamespace(headers=headers_snapshot), scope="admin")


def init_request_app() -> Optional[Any]:
    if not is_catalyst_mode() or not has_request_context() or zcatalyst_sdk is None:
        return None
    if getattr(g, "zc_app", None) is not None:
        return g.zc_app
    has_hdr = any(k.lower().startswith("x-zc-") for k in request.headers.keys())
    if not has_hdr and not os.environ.get("CATALYST_OPTIONS"):
        return None
    g.zc_app = zcatalyst_sdk.initialize(req=request, scope="admin")
    return g.zc_app


def get_app(headers_snapshot: Optional[Dict[str, str]] = None):
    if zcatalyst_sdk is None:
        raise RuntimeError("zcatalyst_sdk no está instalado")
    if has_request_context():
        app = getattr(g, "zc_app", None) or init_request_app()
        if app is not None:
            return app
    hs = headers_snapshot or getattr(_THREAD_LOCAL, "headers_snapshot", None)
    if hs:
        return zcatalyst_sdk.initialize(req=SimpleNamespace(headers=hs), scope="admin")
    return zcatalyst_sdk.initialize(scope="admin")


@_perf("auth")
def get_current_catalyst_user() -> Optional[Dict[str, Any]]:
    if not is_catalyst_mode() or zcatalyst_sdk is None:
        return None
    try:
        if has_request_context():
            has_hdr = any(k.lower().startswith("x-zc-") for k in request.headers.keys())
            if has_hdr or os.environ.get("CATALYST_OPTIONS"):
                auth_app = zcatalyst_sdk.initialize(name="ws_user_auth", req=request, scope="user")
                cu = auth_app.user_management().get_current_user()
                return cu if (isinstance(cu, dict) and cu.get("email_id")) else None
        app = get_app()
        cu = app.user_management().get_current_user()
        return cu if (isinstance(cu, dict) and cu.get("email_id")) else None
    except Exception as exc:
        if has_request_context() and (request.cookies or request.headers.get("Authorization")):
            print(f"[AUTH] get_current_user falló en {request.path}: {type(exc).__name__}: {str(exc)[:200]}", flush=True)
        return None


def invite_catalyst_user(email: str, nombre: str = "") -> Dict[str, Any]:
    if not is_catalyst_mode():
        return {"invited": False, "error": "Modo local"}
    em = (email or "").strip().lower()
    partes = [p for p in str(nombre or "").split() if p]
    details: Dict[str, Any] = {"first_name": partes[0] if partes else em.split("@", 1)[0], "email_id": em}
    if len(partes) > 1:
        details["last_name"] = " ".join(partes[1:])
    try:
        res = get_app().user_management().register_user({"platform_type": "web"}, details)
        return {"invited": True, "detail": res}
    except Exception as exc:
        return {"invited": False, "error": str(exc)}


# ------------------------------------------------------------------ Semáforo global + Reintentos 429
_DS_SEM_LOCK = threading.Lock()
_DS_SEM_LIMIT = -1
_DS_SEM: Optional[threading.BoundedSemaphore] = None


def _ds_max_concurrent() -> int:
    try:
        v = int(os.environ.get("MARVAL_DS_MAX_CONCURRENT", "8"))
    except ValueError:
        v = 8
    return 0 if v <= 0 else min(20, v)


@contextlib.contextmanager
def _ds_slot():
    global _DS_SEM_LIMIT, _DS_SEM
    lim = _ds_max_concurrent()
    if lim <= 0:
        yield
        return
    with _DS_SEM_LOCK:
        if _DS_SEM is None or _DS_SEM_LIMIT != lim:
            _DS_SEM = threading.BoundedSemaphore(lim)
            _DS_SEM_LIMIT = lim
        sem = _DS_SEM
    sem.acquire()
    try:
        yield
    finally:
        sem.release()


def _with_retry(fn: Callable[[], Any], retries: int = 5, delay: float = 0.8):
    for attempt in range(retries):
        try:
            with _ds_slot():
                return fn()
        except Exception as exc:
            low = str(exc).lower()
            transient = any(
                t in low for t in ("429", "too many", "concurrency", "timeout", "500", "502", "503", "504", "connection")
            )
            if transient and attempt < retries - 1:
                time.sleep(min(8.0, delay * (1.6 ** attempt)) + random.uniform(0.1, 0.4))
                continue
            raise


def _with_net_retry(fn: Callable[[], Any], retries: int = 4, delay: float = 0.6):
    """Reintenta llamadas HTTP a Stratus ante errores transitorios sin ocupar el semáforo de Data Store."""
    for attempt in range(retries):
        try:
            return fn()
        except Exception as exc:
            low = str(exc).lower()
            transient = any(
                t in low for t in ("429", "too many", "timeout", "500", "502", "503", "504", "connection", "reset")
            )
            if transient and attempt < retries - 1:
                time.sleep(min(6.0, delay * (1.6 ** attempt)) + random.uniform(0.1, 0.35))
                continue
            raise


# ------------------------------------------------------------------ Helpers ZCQL V2 y CRUD ligero
def zcql_escape(val: Any) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, (int, float)):
        return str(val)
    s = str(val).replace("\\", "\\\\").replace("'", "''")
    return f"'{s}'"


def _format_float(v: float) -> str:
    if not math.isfinite(v):
        return "0"
    r = round(v, 4)
    if r == 0:
        return "0"
    s = f"{r:.4f}".rstrip("0").rstrip(".")
    return "0" if s in ("", "-0") else s


def _clean_row(row: Dict[str, Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for k, v in row.items():
        if v is None:
            continue
        out[k] = _format_float(v) if isinstance(v, float) else v
    return out


def _unwrap_zcql_row(row: Dict[str, Any], primary_table: Optional[str] = None) -> Dict[str, Any]:
    if not isinstance(row, dict):
        return {}
    out: Dict[str, Any] = {}
    for k, v in row.items():
        if isinstance(v, dict):
            if primary_table and k == primary_table:
                out.update(v)
            else:
                for ck, cv in v.items():
                    out.setdefault(ck, cv)
        else:
            out[k] = v
    return out


def _local_filter(rows: List[Dict[str, Any]], where: str) -> List[Dict[str, Any]]:
    """Evaluador simple de cláusulas WHERE (=, <>, IN, AND) para modo local."""
    if not where or not where.strip():
        return list(rows)
    import re
    clauses = re.split(r"\s+AND\s+", where.strip(), flags=re.I)
    out = list(rows)
    for cl in clauses:
        cl = cl.strip()
        m_in = re.match(r"^(\w+)\s+IN\s*\((.+)\)$", cl, flags=re.I)
        if m_in:
            col = m_in.group(1)
            vals = {v.strip().strip("'").replace("''", "'") for v in m_in.group(2).split(",")}
            out = [r for r in out if str(r.get(col) if r.get(col) is not None else "") in vals]
            continue
        m_op = re.match(r"^(\w+)\s*(=|<>|!=)\s*(.+)$", cl)
        if m_op:
            col, op, raw = m_op.group(1), m_op.group(2), m_op.group(3).strip()
            val = raw[1:-1].replace("''", "'").replace("\\\\", "\\") if (raw.startswith("'") and raw.endswith("'")) else raw
            if op == "=":
                out = [r for r in out if str(r.get(col) if r.get(col) is not None else "") == val]
            else:
                out = [r for r in out if str(r.get(col) if r.get(col) is not None else "") != val]
    return out


@_perf("zcql")
def zcql_query(sql: str, primary_table: Optional[str] = None, headers_snapshot=None) -> List[Dict[str, Any]]:
    if not is_catalyst_mode():
        return _local_zcql(sql, primary_table)
    app = get_app(headers_snapshot)
    rows = _with_retry(lambda: app.zcql().execute_query(sql) or [])
    return [_unwrap_zcql_row(r, primary_table=primary_table) for r in rows]


def _local_zcql(sql: str, primary_table: Optional[str] = None) -> List[Dict[str, Any]]:
    import re
    st = _local_store()
    m = re.match(r"^\s*SELECT\s+(.+?)\s+FROM\s+(\w+)(.*)$", sql.strip(), flags=re.I)
    if not m:
        return []
    cols_s, tbl, rest = m.group(1).strip(), m.group(2).strip(), m.group(3).strip()
    limit, offset = None, 1
    ml = re.search(r"\bLIMIT\s+(\d+)(?:\s+OFFSET\s+(\d+))?$", rest, flags=re.I)
    if ml:
        limit = int(ml.group(1))
        offset = int(ml.group(2) or 1)
        rest = rest[:ml.start()].strip()
    mo = re.search(r"\bORDER\s+BY\s+(.+)$", rest, flags=re.I)
    order_by = mo.group(1).strip() if mo else ""
    if mo:
        rest = rest[:mo.start()].strip()
    mw = re.match(r"^WHERE\s+(.+)$", rest, flags=re.I)
    where = mw.group(1).strip() if mw else ""
    with st.lock:
        rows = [dict(r) for r in _local_filter(st.table_rows(tbl), where)]
    if cols_s.upper().startswith("COUNT("):
        return [{"COUNT(ROWID)": len(rows)}]
    if order_by:
        for ob in reversed([x.strip() for x in order_by.split(",")]):
            parts = ob.split()
            col = parts[0]
            desc = len(parts) > 1 and parts[1].upper() == "DESC"
            rows.sort(key=lambda r: (int(r[col]) if col == "ROWID" else str(r.get(col) or "")), reverse=desc)
    start = max(0, offset - 1)
    if limit is not None:
        rows = rows[start : start + limit]
    elif start:
        rows = rows[start:]
    if cols_s != "*":
        cols = [c.strip() for c in cols_s.split(",")]
        rows = [{c: r.get(c) for c in cols} for r in rows]
    return rows


def zcql_fetch_all(
    table: str,
    columns: str = "*",
    where: str = "",
    order_by: str = "",
    page_size: int = 300,
    headers_snapshot=None,
) -> List[Dict[str, Any]]:
    w = f" WHERE {where}" if where else ""
    if not is_catalyst_mode():
        ob = f" ORDER BY {order_by}" if order_by else " ORDER BY ROWID"
        return _local_zcql(f"SELECT {columns} FROM {table}{w}{ob}", primary_table=table)

    def _run(ob: str) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        offset = 1
        while True:
            sql = f"SELECT {columns} FROM {table}{w}{ob} LIMIT {page_size} OFFSET {offset}"
            batch = zcql_query(sql, primary_table=table, headers_snapshot=headers_snapshot)
            out.extend(batch)
            if len(batch) < page_size:
                break
            offset += page_size
        return out

    if order_by:
        return _run(f" ORDER BY {order_by}")
    first = zcql_query(f"SELECT {columns} FROM {table}{w} LIMIT {page_size} OFFSET 1", primary_table=table, headers_snapshot=headers_snapshot)
    if len(first) < page_size:
        return first
    try:
        return _run(" ORDER BY ROWID")
    except Exception:
        out = list(first)
        offset = 1 + page_size
        while True:
            batch = zcql_query(f"SELECT {columns} FROM {table}{w} LIMIT {page_size} OFFSET {offset}", primary_table=table, headers_snapshot=headers_snapshot)
            out.extend(batch)
            if len(batch) < page_size:
                break
            offset += page_size
        return out


@_perf("rest_write")
def insert_row(table_name: str, row: Dict[str, Any], headers_snapshot=None) -> Dict[str, Any]:
    clean = _clean_row(row)
    if not is_catalyst_mode():
        st = _local_store()
        with st.lock:
            rec = {"ROWID": st.next_rowid(), **clean}
            st.table_rows(table_name).append(rec)
            st._save()
            return dict(rec)
    tbl = get_app(headers_snapshot).datastore().table(table_name)
    return _with_retry(lambda: tbl.insert_row(clean))


def insert_rows(table_name: str, rows: List[Dict[str, Any]], chunk_size: int = 200, headers_snapshot=None) -> List[Dict[str, Any]]:
    if not rows:
        return []
    if not is_catalyst_mode():
        st = _local_store()
        out = []
        with st.lock:
            trows = st.table_rows(table_name)
            for r in rows:
                rec = {"ROWID": st.next_rowid(), **_clean_row(r)}
                trows.append(rec)
                out.append(dict(rec))
            st._save()
        return out
    chunks = [[_clean_row(r) for r in rows[i : i + chunk_size]] for i in range(0, len(rows), chunk_size)]
    hs = headers_snapshot or capture_request_headers()

    def _do(chunk):
        ensure_thread_app(hs)
        tbl = get_app(hs).datastore().table(table_name)
        return _perf("rest_write")(_with_retry)(lambda c=chunk: tbl.insert_rows(c) or [])

    if len(chunks) == 1:
        return _do(chunks[0])
    out: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=min(4, len(chunks))) as pool:
        for res in pool.map(_do, chunks):
            out.extend(res)
    return out


@_perf("rest_write")
def update_row(table_name: str, row: Dict[str, Any], headers_snapshot=None) -> Dict[str, Any]:
    clean = _clean_row(row)
    if not is_catalyst_mode():
        st = _local_store()
        rid = str(clean.get("ROWID") or "")
        with st.lock:
            for rec in st.table_rows(table_name):
                if str(rec.get("ROWID")) == rid:
                    rec.update(clean)
                    st._save()
                    return dict(rec)
            return dict(clean)
    tbl = get_app(headers_snapshot).datastore().table(table_name)
    return _with_retry(lambda: tbl.update_row(clean))


def update_rows(table_name: str, rows: List[Dict[str, Any]], chunk_size: int = 200, headers_snapshot=None) -> List[Dict[str, Any]]:
    if not rows:
        return []
    if not is_catalyst_mode():
        st = _local_store()
        out = []
        with st.lock:
            idx = {str(r.get("ROWID")): r for r in st.table_rows(table_name)}
            for r in rows:
                c = _clean_row(r)
                rec = idx.get(str(c.get("ROWID") or ""))
                if rec is not None:
                    rec.update(c)
                    out.append(dict(rec))
            st._save()
        return out
    chunks = [[_clean_row(r) for r in rows[i : i + chunk_size]] for i in range(0, len(rows), chunk_size)]
    hs = headers_snapshot or capture_request_headers()

    def _do(chunk):
        ensure_thread_app(hs)
        tbl = get_app(hs).datastore().table(table_name)
        return _perf("rest_write")(_with_retry)(lambda c=chunk: tbl.update_rows(c) or [])

    if len(chunks) == 1:
        return _do(chunks[0])
    out: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=min(4, len(chunks))) as pool:
        for res in pool.map(_do, chunks):
            out.extend(res)
    return out


def delete_by_rowids(table_name: str, rowids: List[Any], headers_snapshot=None) -> int:
    if not rowids:
        return 0
    if not is_catalyst_mode():
        st = _local_store()
        kill = {str(x) for x in rowids}
        with st.lock:
            trows = st.table_rows(table_name)
            antes = len(trows)
            st.tables[table_name] = [r for r in trows if str(r.get("ROWID")) not in kill]
            st._save()
            return antes - len(st.tables[table_name])
    chunks = [[str(x) for x in rowids[i : i + 200]] for i in range(0, len(rowids), 200)]
    hs = headers_snapshot or capture_request_headers()

    def _do(chunk):
        ensure_thread_app(hs)
        tbl = get_app(hs).datastore().table(table_name)
        _perf("rest_write")(_with_retry)(lambda c=chunk: tbl.delete_rows(c))
        return len(chunk)

    if len(chunks) == 1:
        return _do(chunks[0])
    with ThreadPoolExecutor(max_workers=min(4, len(chunks))) as pool:
        return sum(pool.map(_do, chunks))


def delete_where(table_name: str, where: str, headers_snapshot=None) -> int:
    rows = zcql_fetch_all(table_name, "ROWID", where=where, headers_snapshot=headers_snapshot)
    return delete_by_rowids(table_name, [r["ROWID"] for r in rows if r.get("ROWID") is not None], headers_snapshot=headers_snapshot)


# ------------------------------------------------------------------ Stratus (Object Storage)
def _local_stratus_dir() -> str:
    d = os.path.join(_local_store().base_dir, "stratus")
    os.makedirs(d, exist_ok=True)
    return d


def _bucket(headers_snapshot=None):
    return get_app(headers_snapshot).stratus().bucket(stratus_bucket_name())


_WIN_RESERVED = {"con", "prn", "aux", "nul"} | {f"com{i}" for i in range(1, 10)} | {f"lpt{i}" for i in range(1, 10)}


def _local_stratus_path(object_key: str) -> str:
    parts = []
    for seg in object_key.replace("\\", "/").split("/"):
        if not seg:
            continue
        base = seg.split(".", 1)[0].lower()
        parts.append(f"_win_{seg}" if base in _WIN_RESERVED else seg)
    return os.path.join(_local_stratus_dir(), *parts)


def _parse_stratus_ts(val: Any) -> Optional[float]:
    if val is None or val == "":
        return None
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).strip()
    if not s:
        return None
    try:
        iso = s[:-1] + "+00:00" if s.endswith("Z") else s
        dt = datetime.fromisoformat(iso)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        pass
    try:
        dt = parsedate_to_datetime(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return None


@_perf("stratus")
def stratus_put(object_key: str, data: bytes, content_type: str = "application/octet-stream", headers_snapshot=None) -> str:
    if not is_catalyst_mode():
        p = _local_stratus_path(object_key)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        tmp = p + f".{uuid.uuid4().hex[:6]}.tmp"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, p)
        return object_key
    bkt = _bucket(headers_snapshot)
    opts: Dict[str, Any] = {"overwrite": "true"}
    if content_type:
        opts["content_type"] = content_type
    req = getattr(bkt, "_requester", None)
    old_to = getattr(req, "_timeout", None)
    if req is not None and old_to is not None:
        try:
            req._timeout = (60, 180)
        except Exception:
            old_to = None
    try:
        _with_net_retry(lambda: bkt.put_object(key=object_key, body=data, options=opts))
    finally:
        if req is not None and old_to is not None:
            try:
                req._timeout = old_to
            except Exception:
                pass
    return object_key


@_perf("stratus")
def stratus_get(object_key: str, headers_snapshot=None) -> bytes:
    if not is_catalyst_mode():
        p = _local_stratus_path(object_key)
        with open(p, "rb") as f:
            return f.read()
    resp = _with_net_retry(lambda: _bucket(headers_snapshot).get_object(key=object_key))
    if isinstance(resp, (bytes, bytearray)):
        return bytes(resp)
    if hasattr(resp, "content"):
        return resp.content
    if hasattr(resp, "read"):
        return resp.read()
    return bytes(resp or b"")


@_perf("stratus")
def stratus_delete(object_key: str, headers_snapshot=None) -> None:
    if not is_catalyst_mode():
        p = _local_stratus_path(object_key)
        try:
            os.remove(p)
        except OSError:
            pass
        return
    try:
        _bucket(headers_snapshot).delete_object(key=object_key)
    except Exception:
        pass


@_perf("stratus")
def stratus_delete_many(object_keys: List[str], headers_snapshot=None) -> int:
    """Elimina múltiples objetos en Stratus en lotes de hasta 100 claves (compatible con zcatalyst_sdk 1.5.0)."""
    clean = list(dict.fromkeys(str(k) for k in (object_keys or []) if k))
    if not clean:
        return 0
    if not is_catalyst_mode():
        deleted = 0
        for k in clean:
            p = _local_stratus_path(k)
            try:
                os.remove(p)
                deleted += 1
            except OSError:
                pass
        return deleted
    bkt = _bucket(headers_snapshot)
    deleted = 0
    for i in range(0, len(clean), 100):
        chunk = clean[i : i + 100]
        if hasattr(bkt, "delete_objects"):
            try:
                _with_net_retry(lambda c=chunk: bkt.delete_objects([{"key": k} for k in c]))
                deleted += len(chunk)
                continue
            except Exception:
                pass
        for k in chunk:
            try:
                bkt.delete_object(key=k)
                deleted += 1
            except Exception:
                pass
    return deleted


@_perf("stratus")
def stratus_list(prefix: str = "", headers_snapshot=None) -> List[Dict[str, Any]]:
    if not is_catalyst_mode():
        root = _local_stratus_dir()
        out = []
        for dirpath, _, files in os.walk(root):
            for fn in files:
                if fn.endswith(".tmp"):
                    continue
                fp = os.path.join(dirpath, fn)
                rel = os.path.relpath(fp, root).replace(os.sep, "/")
                if not prefix or rel.startswith(prefix):
                    st = os.stat(fp)
                    out.append({"key": rel, "size": st.st_size, "last_modified_ts": st.st_mtime})
        return out
    bkt = _bucket(headers_snapshot)
    if not hasattr(bkt, "list_paged_objects"):
        return []
    out: List[Dict[str, Any]] = []
    next_token = None
    while True:
        kw: Dict[str, Any] = {"max_keys": 500}
        if prefix:
            kw["prefix"] = prefix
        if next_token:
            kw["next_token"] = next_token
        res = _with_net_retry(lambda k=dict(kw): bkt.list_paged_objects(**k)) or {}
        contents = res.get("contents") or []
        for obj in contents:
            if hasattr(obj, "to_dict"):
                d = obj.to_dict() or {}
            elif hasattr(obj, "object_details") and isinstance(obj.object_details, dict):
                d = obj.object_details
            elif isinstance(obj, dict):
                d = obj
            else:
                d = {"key": getattr(obj, "key", ""), "size": getattr(obj, "size", 0), "last_modified": getattr(obj, "last_modified", None)}
            k = str(d.get("key") or "")
            if not k:
                continue
            sz = int(d.get("size") or 0)
            lm = d.get("last_modified")
            out.append({
                "key": k,
                "size": sz,
                "last_modified": lm,
                "last_modified_ts": _parse_stratus_ts(lm),
                "raw": obj,
            })
        trunc = res.get("truncated")
        is_trunc = trunc if isinstance(trunc, bool) else str(trunc or "").strip().lower() == "true"
        next_token = res.get("next_continuation_token")
        if not is_trunc or not next_token:
            break
    return out


def stratus_put_json_gz(object_key: str, payload: Any, headers_snapshot=None) -> str:
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=6) as gz:
        if isinstance(payload, list):
            gz.write(b"[")
            for idx, item in enumerate(payload):
                if idx:
                    gz.write(b",")
                gz.write(json.dumps(item, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
            gz.write(b"]")
        else:
            gz.write(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    return stratus_put(object_key, buf.getvalue(), content_type="application/gzip", headers_snapshot=headers_snapshot)


def stratus_get_json_gz(object_key: str, headers_snapshot=None) -> Any:
    raw = stratus_get(object_key, headers_snapshot=headers_snapshot)
    return json.loads(gzip.decompress(raw).decode("utf-8"))


# ------------------------------------------------------------------ Catalyst Cache
_SEGMENT_ID_CACHE: Dict[str, Any] = {}


def _segment(headers_snapshot=None):
    cache = get_app(headers_snapshot).cache()
    name = cache_segment_name()
    seg_id = _SEGMENT_ID_CACHE.get(name)
    if seg_id is None:
        try:
            for s in (cache.get_all_segment() or []):
                sd = s.to_dict() if hasattr(s, "to_dict") else (s if isinstance(s, dict) else {})
                if sd.get("segment_name") == name:
                    seg_id = sd.get("id")
                    _SEGMENT_ID_CACHE[name] = seg_id
                    break
        except Exception:
            seg_id = None
    return cache.segment(seg_id) if seg_id else cache.segment()


@_perf("cache")
def cache_get(key: str, headers_snapshot=None) -> Optional[str]:
    if not is_catalyst_mode():
        st = _local_store()
        with st.lock:
            val = st.cache.get(key)
            if not val:
                return None
            v, exp = val
            if exp and time.time() > exp:
                st.cache.pop(key, None)
                return None
            return v
    try:
        return _segment(headers_snapshot).get_value(key)
    except Exception:
        return None


@_perf("cache")
def cache_put(key: str, value: str, expiry_hours: int = 12, headers_snapshot=None) -> None:
    if not is_catalyst_mode():
        st = _local_store()
        with st.lock:
            st.cache[key] = (str(value), time.time() + expiry_hours * 3600)
        return
    try:
        seg = _segment(headers_snapshot)
        try:
            seg.update(key, str(value), expiry=expiry_hours)
        except Exception:
            seg.put(key, str(value), expiry=expiry_hours)
    except Exception:
        pass


@_perf("cache")
def cache_delete(key: str, headers_snapshot=None) -> None:
    if not is_catalyst_mode():
        st = _local_store()
        with st.lock:
            st.cache.pop(key, None)
        return
    try:
        _segment(headers_snapshot).delete(key)
    except Exception:
        pass


# ------------------------------------------------------------------ Usuarios WorkSpace (ws_usuarios)
_WS_USERS_LOCK = threading.Lock()
_WS_USERS_CACHE: Dict[str, Any] = {"ver": None, "ts": 0.0, "by_email": None}


def _parse_bool(val: Any, default: bool = True) -> bool:
    if val is None:
        return default
    if isinstance(val, bool):
        return val
    s = str(val).strip().lower()
    if s in ("true", "1", "si", "sí", "yes"):
        return True
    if s in ("false", "0", "no"):
        return False
    return default


def _ws_norm_user(r: Dict[str, Any]) -> Dict[str, Any]:
    email = str(r.get("email") or "").strip().lower()
    try:
        perm = json.loads(r.get("permisos_json") or "{}")
        if not isinstance(perm, dict):
            perm = {}
    except Exception:
        perm = {}
    return {
        "ROWID": str(r.get("ROWID") or ""),
        "email": email,
        "correo": email,
        "prefijo": str(r.get("prefijo") or (email.split("@", 1)[0] if "@" in email else email)).strip().lower(),
        "nombre": str(r.get("nombre") or email),
        "rol": "admin" if str(r.get("rol") or "").strip().lower() == "admin" else "usuario",
        "cargo": str(r.get("cargo") or ""),
        "area": str(r.get("area") or "cartera"),
        "activo": _parse_bool(r.get("activo"), True),
        "permisos": perm,
        "catalyst_user_id": str(r.get("catalyst_user_id") or ""),
        "ultimo_ingreso": str(r.get("ultimo_ingreso") or ""),
        "actualizado_por": str(r.get("actualizado_por") or ""),
        "actualizado_en": str(r.get("actualizado_en") or ""),
    }


def ws_usuarios_listar(headers_snapshot=None, force: bool = False) -> Dict[str, Dict[str, Any]]:
    ahora = time.monotonic()
    with _WS_USERS_LOCK:
        if not force and _WS_USERS_CACHE["by_email"] is not None and (ahora - _WS_USERS_CACHE["ts"]) < 5.0:
            return dict(_WS_USERS_CACHE["by_email"])
    ver = cache_get("ws_users_ver", headers_snapshot=headers_snapshot) or "0"
    with _WS_USERS_LOCK:
        if not force and _WS_USERS_CACHE["by_email"] is not None and _WS_USERS_CACHE["ver"] == ver:
            _WS_USERS_CACHE["ts"] = ahora
            return dict(_WS_USERS_CACHE["by_email"])
    rows = zcql_fetch_all("ws_usuarios", "*", headers_snapshot=headers_snapshot)
    by_email = {u["email"]: u for u in (_ws_norm_user(r) for r in rows) if u["email"]}
    with _WS_USERS_LOCK:
        _WS_USERS_CACHE.update(ver=ver, ts=time.monotonic(), by_email=by_email)
    return dict(by_email)


def ws_usuario_obtener(email: str, headers_snapshot=None) -> Optional[Dict[str, Any]]:
    em = (email or "").strip().lower()
    if not em:
        return None
    return ws_usuarios_listar(headers_snapshot=headers_snapshot).get(em)


def ws_usuario_guardar(data: Dict[str, Any], actor_email: str = "", headers_snapshot=None) -> Dict[str, Any]:
    em = str(data.get("email") or data.get("correo") or "").strip().lower()
    if not em:
        raise ValueError("Correo electrónico obligatorio")
    ahora = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    payload = {
        "email": em,
        "prefijo": str(data.get("prefijo") or em.split("@", 1)[0]).strip().lower(),
        "nombre": str(data.get("nombre") or em).strip(),
        "rol": "admin" if str(data.get("rol") or "").strip().lower() == "admin" else "usuario",
        "cargo": str(data.get("cargo") or "").strip(),
        "area": str(data.get("area") or "cartera").strip(),
        "activo": "true" if _parse_bool(data.get("activo"), True) else "false",
        "permisos_json": json.dumps(data.get("permisos") or {}, ensure_ascii=False),
        "catalyst_user_id": str(data.get("catalyst_user_id") or ""),
        "ultimo_ingreso": str(data.get("ultimo_ingreso") or ""),
        "actualizado_por": actor_email or "",
        "actualizado_en": ahora,
    }
    ex = zcql_query(f"SELECT ROWID FROM ws_usuarios WHERE email={zcql_escape(em)} LIMIT 1", primary_table="ws_usuarios", headers_snapshot=headers_snapshot)
    if ex:
        res = update_row("ws_usuarios", {"ROWID": str(ex[0]["ROWID"]), **payload}, headers_snapshot=headers_snapshot)
    else:
        res = insert_row("ws_usuarios", payload, headers_snapshot=headers_snapshot)
    cache_put("ws_users_ver", uuid.uuid4().hex[:12], expiry_hours=24, headers_snapshot=headers_snapshot)
    with _WS_USERS_LOCK:
        _WS_USERS_CACHE["by_email"] = None
    return _ws_norm_user({**payload, **(res if isinstance(res, dict) else {})})


def ws_usuario_registrar_ingreso(email: str, prefijo: str, catalyst_user_id: str, nombre: str = "", headers_snapshot=None) -> None:
    em = (email or "").strip().lower()
    if not em:
        return
    try:
        ex = zcql_query(f"SELECT ROWID, nombre, prefijo FROM ws_usuarios WHERE email={zcql_escape(em)} LIMIT 1", primary_table="ws_usuarios", headers_snapshot=headers_snapshot)
        if not ex:
            return
        upd = {
            "ROWID": str(ex[0]["ROWID"]),
            "ultimo_ingreso": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            "catalyst_user_id": str(catalyst_user_id or ""),
        }
        if prefijo and not ex[0].get("prefijo"):
            upd["prefijo"] = prefijo
        if nombre and (not ex[0].get("nombre") or ex[0].get("nombre") == em):
            upd["nombre"] = nombre
        update_row("ws_usuarios", upd, headers_snapshot=headers_snapshot)
    except Exception:
        pass
