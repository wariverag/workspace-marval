"""Motor Lakehouse genérico 100% Zoho Catalyst (Stratus Parquet + DuckDB + ws_manifest + Cache).

Reutilizable por todos los módulos del WorkSpace (dian, recaudo, bancos, desistimientos, recursos):
- Archivos .parquet inmutables y comprimidos con ZSTD en Catalyst Stratus (o carpeta local en modo local).
- Punteros atómicos por partición en Data Store (ws_manifest) + versión global en Catalyst Cache.
- Sincronización incremental y atómica en /tmp/lakehouse/<modulo>/ con poda local y GC diferido en Stratus.
- Instancia raíz DuckDB (:memory:) compartida con techo global de memoria (MARVAL_DUCKDB_MEM, defecto 384MB)
  y cursores aislados por hilo vía root.cursor() en threading.local() (segura en Waitress multihilo).
"""
import hashlib
import json
import os
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import duckdb
import pandas as pd

from core import catalyst_client as cc
from core import locks_jobs as lj


def lakehouse_tmp_root() -> str:
    env_tmp = os.environ.get("MARVAL_LAKEHOUSE_TMP", "").strip()
    if env_tmp:
        return env_tmp
    if not cc.is_catalyst_mode():
        return os.path.join(cc._local_store().base_dir, "tmp_cache")
    return "/tmp/lakehouse"


def _duckdb_mem() -> str:
    return os.environ.get("MARVAL_DUCKDB_MEM", "384MB").strip() or "384MB"


def _duckdb_threads() -> int:
    try:
        return max(1, min(4, int(os.environ.get("MARVAL_DUCKDB_THREADS", "2"))))
    except ValueError:
        return 2


def _ds_ver_ttl() -> float:
    try:
        return max(0.0, float(os.environ.get("MARVAL_DS_VER_TTL", "2.0")))
    except ValueError:
        return 2.0


def _safe_part(s: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]", "_", str(s or "all").strip()) or "all"


def _sql_ident(name: str) -> str:
    if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", name):
        raise ValueError(f"Identificador SQL inválido: {name}")
    return name


def _sql_str(val: str) -> str:
    return "'" + str(val).replace("'", "''") + "'"


# ------------------------------------------------------------------ Pool DuckDB: raíz compartida + cursor por hilo
_DUCK_ROOT_LOCK = threading.Lock()
_DUCK_ROOT: Optional[duckdb.DuckDBPyConnection] = None
_DUCK_ROOT_CFG: Optional[Tuple[str, int, str]] = None
_DUCK_ROOT_EPOCH: int = 0
_DUCK_LOCAL = threading.local()


def _get_duckdb_root() -> Tuple[duckdb.DuckDBPyConnection, int]:
    """Mantiene una única instancia DuckDB :memory: compartida para aplicar un techo global real de RAM."""
    global _DUCK_ROOT, _DUCK_ROOT_CFG, _DUCK_ROOT_EPOCH
    mem = _duckdb_mem()
    thr = _duckdb_threads()
    spill_dir = os.path.join(lakehouse_tmp_root(), "_spill")
    cfg = (mem, thr, spill_dir)
    with _DUCK_ROOT_LOCK:
        if _DUCK_ROOT is not None and _DUCK_ROOT_CFG == cfg:
            return _DUCK_ROOT, _DUCK_ROOT_EPOCH
        if _DUCK_ROOT is not None:
            try:
                _DUCK_ROOT.close()
            except Exception:
                pass
            _DUCK_ROOT = None
        os.makedirs(spill_dir, exist_ok=True)
        root = duckdb.connect(":memory:")
        root.execute(f"SET memory_limit = {_sql_str(mem)}")
        root.execute(f"SET threads = {thr}")
        root.execute(f"SET temp_directory = {_sql_str(spill_dir)}")
        _DUCK_ROOT = root
        _DUCK_ROOT_CFG = cfg
        _DUCK_ROOT_EPOCH += 1
        return _DUCK_ROOT, _DUCK_ROOT_EPOCH


def get_duckdb() -> duckdb.DuckDBPyConnection:
    """Devuelve un cursor DuckDB aislado por hilo sobre la instancia raíz compartida (thread-safe para Waitress)."""
    root, epoch = _get_duckdb_root()
    con = getattr(_DUCK_LOCAL, "con", None)
    con_epoch = getattr(_DUCK_LOCAL, "epoch", -1)
    if con is not None and con_epoch == epoch:
        return con
    if con is not None:
        try:
            con.close()
        except Exception:
            pass
    cur = root.cursor()
    _DUCK_LOCAL.con = cur
    _DUCK_LOCAL.epoch = epoch
    _DUCK_LOCAL.bound_views = {}
    return cur


def close_thread_duckdb() -> None:
    con = getattr(_DUCK_LOCAL, "con", None)
    if con is not None:
        try:
            con.close()
        except Exception:
            pass
        _DUCK_LOCAL.con = None
    _DUCK_LOCAL.epoch = -1
    _DUCK_LOCAL.bound_views = {}


def reset_duckdb_root() -> None:
    """Cierra y reinicia la instancia raíz compartida de DuckDB (útil en tests o cambios de configuración)."""
    global _DUCK_ROOT, _DUCK_ROOT_CFG
    close_thread_duckdb()
    with _DUCK_ROOT_LOCK:
        if _DUCK_ROOT is not None:
            try:
                _DUCK_ROOT.close()
            except Exception:
                pass
            _DUCK_ROOT = None
            _DUCK_ROOT_CFG = None


# ------------------------------------------------------------------ Helpers de escritura Parquet (ZSTD nativo)
def _rows_to_dataframe(rows: Sequence[Dict[str, Any]], schema: Sequence[Tuple[str, str]]) -> pd.DataFrame:
    """Construye un DataFrame con dtypes compatibles con DuckDB 1.2.x y Pandas 3.x (evita StringDtype 'str')."""
    cols = [c for c, _ in schema]
    if not rows:
        series_empty: Dict[str, pd.Series] = {}
        for c, t in schema:
            if t in ("BIGINT", "INTEGER"):
                series_empty[c] = pd.Series([], dtype="int64")
            elif t == "DOUBLE":
                series_empty[c] = pd.Series([], dtype="float64")
            else:
                series_empty[c] = pd.Series([], dtype="object")
        return pd.DataFrame(series_empty, columns=cols)
    data: Dict[str, List[Any]] = {c: [] for c in cols}
    for r in rows:
        for c, t in schema:
            v = r.get(c)
            if t in ("BIGINT", "INTEGER"):
                if v is None or v == "":
                    data[c].append(0)
                else:
                    try:
                        data[c].append(int(float(v)))
                    except Exception:
                        data[c].append(0)
            elif t == "DOUBLE":
                if v is None or v == "":
                    data[c].append(0.0)
                else:
                    try:
                        data[c].append(float(v))
                    except Exception:
                        data[c].append(0.0)
            else:
                data[c].append("" if v is None else str(v))
    series_map: Dict[str, pd.Series] = {}
    for c, t in schema:
        if t in ("BIGINT", "INTEGER"):
            series_map[c] = pd.Series(data[c], dtype="int64")
        elif t == "DOUBLE":
            series_map[c] = pd.Series(data[c], dtype="float64")
        else:
            # En Pandas 3.x el dtype de texto por defecto es StringDtype ('str'), no reconocido por DuckDB 1.2.2 en con.register().
            series_map[c] = pd.Series(data[c], dtype="object")
    return pd.DataFrame(series_map, columns=cols)


def write_parquet_zstd(
    rows: Sequence[Dict[str, Any]],
    schema: Sequence[Tuple[str, str]],
    dest_path: str,
) -> int:
    """Escribe `rows` a `dest_path` en formato Parquet ZSTD usando DuckDB nativo (sin pyarrow)."""
    os.makedirs(os.path.dirname(dest_path), exist_ok=True)
    df = _rows_to_dataframe(rows, schema)
    n_rows = len(df)
    con = get_duckdb()
    tmp_view = f"_lh_w_{uuid.uuid4().hex[:10]}"
    tmp_file = f"{dest_path}.{uuid.uuid4().hex[:8]}.tmp.parquet"
    select_exprs = ", ".join(
        f"CAST({_sql_ident(c)} AS {t}) AS {_sql_ident(c)}" for c, t in schema
    )
    con.register(tmp_view, df)
    try:
        con.execute(
            f"COPY (SELECT {select_exprs} FROM {tmp_view}) "
            f"TO {_sql_str(tmp_file)} (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    finally:
        try:
            con.unregister(tmp_view)
        except Exception:
            pass
        del df
    os.replace(tmp_file, dest_path)
    return n_rows


# ------------------------------------------------------------------ Manifiesto + Sincronización /tmp
class LakehouseManager:
    """Administra manifiesto (ws_manifest), caché de versión, sync incremental a /tmp y vistas DuckDB."""

    def __init__(self, modulo: str, parquet_schemas: Dict[str, List[Tuple[str, str]]]):
        self.modulo = modulo
        self.parquet_schemas = parquet_schemas
        self._lock = threading.RLock()
        self._state: Dict[str, Any] = {
            "cache_ver": None,
            "fetched_at": 0.0,
            "ds_ver": None,
            "ds_ver_at": 0.0,
            "entries": {},   # key_part -> dict(ROWID, modulo, tabla, particion, object_key, version, row_count, meta_json)
            "firma": "0",
        }
        self._sync_lock = threading.Lock()
        self._gc_last: float = 0.0

    def _cache_key(self) -> str:
        return f"lh:{self.modulo}:ver"

    def _ds_cache_key(self) -> str:
        return f"lh:{self.modulo}:ds_ver"

    def _local_path(self, object_key: str) -> str:
        return os.path.join(lakehouse_tmp_root(), object_key.replace("/", os.sep))

    def _make_key(self, tabla: str, particion: str) -> str:
        return f"{self.modulo}|{tabla}|{particion}"

    def _compute_firma(self, entries: Dict[str, Dict[str, Any]], ds_ver: str) -> str:
        parts = sorted(f"{k}:{v.get('version', 0)}:{v.get('object_key', '')}" for k, v in entries.items())
        parts.append(f"ds:{ds_ver}")
        return hashlib.sha1("|".join(parts).encode("utf-8")).hexdigest()[:16]

    def invalidate_local(self) -> None:
        with self._lock:
            self._state["cache_ver"] = None
            self._state["fetched_at"] = 0.0
            self._state["ds_ver"] = None
            self._state["ds_ver_at"] = 0.0

    def bump_version(self, headers_snapshot=None) -> str:
        ver = f"{int(time.time())}_{uuid.uuid4().hex[:8]}"
        cc.cache_put(self._cache_key(), ver, expiry_hours=24, headers_snapshot=headers_snapshot)
        self.invalidate_local()
        return ver

    def bump_ds_version(self, headers_snapshot=None) -> str:
        ver = f"{int(time.time())}_{uuid.uuid4().hex[:8]}"
        cc.cache_put(self._ds_cache_key(), ver, expiry_hours=24, headers_snapshot=headers_snapshot)
        with self._lock:
            self._state["ds_ver"] = ver
            self._state["ds_ver_at"] = time.monotonic()
            self._state["fetched_at"] = 0.0
        return ver

    def get_ds_version(self, force: bool = False, headers_snapshot=None) -> str:
        ttl = _ds_ver_ttl()
        ahora = time.monotonic()
        if not force and ttl > 0:
            with self._lock:
                if self._state["ds_ver"] is not None and (ahora - self._state["ds_ver_at"]) < ttl:
                    return str(self._state["ds_ver"])
        ver = cc.cache_get(self._ds_cache_key(), headers_snapshot=headers_snapshot) or "0"
        with self._lock:
            self._state["ds_ver"] = ver
            self._state["ds_ver_at"] = time.monotonic()
        return ver

    def refresh_manifest(self, force: bool = False, headers_snapshot=None) -> Dict[str, Dict[str, Any]]:
        """Obtiene el manifiesto activo usando Catalyst Cache (1 llamada ~20 ms) con respaldo a ws_manifest."""
        ahora = time.monotonic()
        with self._lock:
            if not force and self._state["cache_ver"] is not None and (ahora - self._state["fetched_at"]) < 2.0:
                return dict(self._state["entries"])

        cver = cc.cache_get(self._cache_key(), headers_snapshot=headers_snapshot)
        with self._lock:
            if not force and cver and self._state["cache_ver"] == cver and self._state["entries"] is not None:
                self._state["fetched_at"] = ahora
                return dict(self._state["entries"])

        with self._sync_lock:
            # Double-check tras tomar el lock (single-flight)
            ahora2 = time.monotonic()
            with self._lock:
                if not force and cver and self._state["cache_ver"] == cver:
                    self._state["fetched_at"] = ahora2
                    return dict(self._state["entries"])

            rows = cc.zcql_fetch_all(
                "ws_manifest",
                "*",
                where=f"modulo={cc.zcql_escape(self.modulo)}",
                headers_snapshot=headers_snapshot,
            )
            entries: Dict[str, Dict[str, Any]] = {}
            for r in rows:
                kp = str(r.get("key_part") or "")
                if not kp:
                    continue
                entries[kp] = {
                    "ROWID": str(r.get("ROWID") or ""),
                    "key_part": kp,
                    "modulo": str(r.get("modulo") or self.modulo),
                    "tabla": str(r.get("tabla") or ""),
                    "particion": str(r.get("particion") or ""),
                    "object_key": str(r.get("object_key") or ""),
                    "version": int(float(r.get("version") or 0)),
                    "row_count": int(float(r.get("row_count") or 0)),
                    "meta_json": str(r.get("meta_json") or "{}"),
                    "updated_at": str(r.get("updated_at") or ""),
                }
            ds_ver = self.get_ds_version(headers_snapshot=headers_snapshot)
            firma = self._compute_firma(entries, ds_ver)
            if not cver:
                cver = firma
                cc.cache_put(self._cache_key(), cver, expiry_hours=24, headers_snapshot=headers_snapshot)
            with self._lock:
                self._state.update(cache_ver=cver, fetched_at=time.monotonic(), entries=entries, firma=firma)
            return dict(entries)

    def firma_estado(self, headers_snapshot=None) -> str:
        entries = self.refresh_manifest(headers_snapshot=headers_snapshot)
        ds_ver = self.get_ds_version(headers_snapshot=headers_snapshot)
        return self._compute_firma(entries, ds_ver)

    def _ensure_local_files(self, object_keys: List[str], headers_snapshot=None) -> List[str]:
        """Descarga en paralelo a /tmp solo las particiones faltantes (con os.replace atómico)."""
        paths: List[str] = []
        missing: List[Tuple[str, str]] = []
        for ok in object_keys:
            if not ok:
                continue
            lp = self._local_path(ok)
            paths.append(lp)
            if not os.path.isfile(lp):
                missing.append((ok, lp))
        if not missing:
            return paths

        hs = headers_snapshot or cc.capture_request_headers()

        def _dl(item: Tuple[str, str]):
            ok, lp = item
            cc.ensure_thread_app(hs)
            raw = cc.stratus_get(ok, headers_snapshot=hs)
            os.makedirs(os.path.dirname(lp), exist_ok=True)
            tmp = f"{lp}.{uuid.uuid4().hex[:6]}.tmp"
            with open(tmp, "wb") as f:
                f.write(raw)
            os.replace(tmp, lp)

        if len(missing) == 1:
            _dl(missing[0])
        else:
            with ThreadPoolExecutor(max_workers=min(4, len(missing))) as pool:
                list(pool.map(_dl, missing))
        return paths

    def partition_paths(
        self,
        tabla: str,
        particiones: Optional[Iterable[str]] = None,
        headers_snapshot=None,
    ) -> List[str]:
        """Retorna rutas locales sincronizadas en /tmp para `tabla` (opcionalmente filtradas por particiones)."""
        entries = self.refresh_manifest(headers_snapshot=headers_snapshot)
        filtro = {str(p) for p in particiones} if particiones is not None else None
        keys: List[str] = []
        for e in entries.values():
            if e["tabla"] != tabla or not e["object_key"]:
                continue
            if filtro is not None and e["particion"] not in filtro:
                continue
            keys.append(e["object_key"])
        keys.sort()
        return self._ensure_local_files(keys, headers_snapshot=headers_snapshot)

    def bind_views(
        self,
        con: duckdb.DuckDBPyConnection,
        tablas: Optional[Iterable[str]] = None,
        particiones_por_tabla: Optional[Dict[str, Iterable[str]]] = None,
        small_tables: Optional[Dict[str, Tuple[Sequence[Dict[str, Any]], Sequence[Tuple[str, str]]]]] = None,
        headers_snapshot=None,
    ) -> None:
        """Crea vistas temporales DuckDB para las tablas Parquet solicitadas y tablas ligeras de Data Store."""
        target = list(tablas) if tablas is not None else list(self.parquet_schemas.keys())
        pt = particiones_por_tabla or {}
        bound = getattr(_DUCK_LOCAL, "bound_views", None)
        if bound is None:
            bound = {}
            _DUCK_LOCAL.bound_views = bound
        for t in target:
            schema = self.parquet_schemas[t]
            paths = self.partition_paths(t, particiones=pt.get(t), headers_snapshot=headers_snapshot)
            sig = (self.modulo, tuple(paths))
            if bound.get(t) == sig:
                continue
            t_id = _sql_ident(t)
            if paths:
                plist = ", ".join(_sql_str(p) for p in paths)
                con.execute(f"CREATE OR REPLACE TEMP VIEW {t_id} AS SELECT * FROM read_parquet([{plist}], union_by_name=true)")
            else:
                cols_sql = ", ".join(f"CAST(NULL AS {typ}) AS {_sql_ident(c)}" for c, typ in schema)
                con.execute(f"CREATE OR REPLACE TEMP VIEW {t_id} AS SELECT {cols_sql} WHERE FALSE")
            bound[t] = sig

        if small_tables:
            for st_name, (st_rows, st_schema) in small_tables.items():
                st_id = _sql_ident(st_name)
                if st_rows:
                    df = _rows_to_dataframe(st_rows, st_schema)
                    reg_name = f"_reg_{st_name}"
                    con.register(reg_name, df)
                    cols_sql = ", ".join(f"CAST({_sql_ident(c)} AS {typ}) AS {_sql_ident(c)}" for c, typ in st_schema)
                    con.execute(f"CREATE OR REPLACE TEMP VIEW {st_id} AS SELECT {cols_sql} FROM {reg_name}")
                else:
                    cols_sql = ", ".join(f"CAST(NULL AS {typ}) AS {_sql_ident(c)}" for c, typ in st_schema)
                    con.execute(f"CREATE OR REPLACE TEMP VIEW {st_id} AS SELECT {cols_sql} WHERE FALSE")

    def query_dicts(
        self,
        sql: str,
        params: Sequence[Any] = (),
        tablas: Optional[Iterable[str]] = None,
        particiones_por_tabla: Optional[Dict[str, Iterable[str]]] = None,
        small_tables: Optional[Dict[str, Tuple[Sequence[Dict[str, Any]], Sequence[Tuple[str, str]]]]] = None,
        headers_snapshot=None,
    ) -> List[Dict[str, Any]]:
        con = get_duckdb()
        self.bind_views(
            con,
            tablas=tablas,
            particiones_por_tabla=particiones_por_tabla,
            small_tables=small_tables,
            headers_snapshot=headers_snapshot,
        )
        cur = con.execute(sql, list(params))
        cols = [d[0] for d in (cur.description or [])]
        return [dict(zip(cols, row)) for row in cur.fetchall()]

    def query_tuples(
        self,
        sql: str,
        params: Sequence[Any] = (),
        tablas: Optional[Iterable[str]] = None,
        particiones_por_tabla: Optional[Dict[str, Iterable[str]]] = None,
        small_tables: Optional[Dict[str, Tuple[Sequence[Dict[str, Any]], Sequence[Tuple[str, str]]]]] = None,
        headers_snapshot=None,
    ) -> List[Tuple[Any, ...]]:
        con = get_duckdb()
        self.bind_views(
            con,
            tablas=tablas,
            particiones_por_tabla=particiones_por_tabla,
            small_tables=small_tables,
            headers_snapshot=headers_snapshot,
        )
        return con.execute(sql, list(params)).fetchall()

    def _fetch_manifest_row(self, key_part: str, headers_snapshot=None) -> Optional[Dict[str, Any]]:
        """Lee en fresco la fila exacta de ws_manifest para evitar colisiones de ROWID o versión obsoleta."""
        rows = cc.zcql_query(
            f"SELECT ROWID, version, object_key FROM ws_manifest WHERE key_part={cc.zcql_escape(key_part)} LIMIT 1",
            primary_table="ws_manifest",
            headers_snapshot=headers_snapshot,
        )
        if not rows:
            return None
        r = rows[0]
        return {
            "ROWID": str(r.get("ROWID") or ""),
            "version": int(float(r.get("version") or 0)),
            "object_key": str(r.get("object_key") or ""),
        }

    # ------------------------------------------------------------------ Escritura atómica por partición
    def write_partition(
        self,
        tabla: str,
        particion: str,
        rows: Sequence[Dict[str, Any]],
        meta: Optional[Dict[str, Any]] = None,
        bump: bool = True,
        headers_snapshot=None,
    ) -> Dict[str, Any]:
        """Escribe una partición Parquet inmutable, la sube a Stratus y actualiza ws_manifest atómicamente."""
        schema = self.parquet_schemas[tabla]
        kp = self._make_key(tabla, particion)
        ex = self._fetch_manifest_row(kp, headers_snapshot=headers_snapshot)
        ahora = time.strftime("%Y-%m-%d %H:%M:%S")

        if not rows:
            if ex and ex.get("ROWID"):
                cc.delete_by_rowids("ws_manifest", [ex["ROWID"]], headers_snapshot=headers_snapshot)
            with self._lock:
                self._state["entries"].pop(kp, None)
            if bump:
                self.bump_version(headers_snapshot=headers_snapshot)
                self._prune_local_tmp(headers_snapshot=headers_snapshot)
            return {"key_part": kp, "version": 0, "rows": 0, "object_key": ""}

        new_ver = (ex["version"] + 1) if ex else 1
        pref = cc.lakehouse_prefix()
        epoch_s = int(time.time())
        obj_key = f"{pref}/{self.modulo}/{tabla}/part={_safe_part(particion)}/v{new_ver}_{epoch_s}_{uuid.uuid4().hex[:6]}.parquet"
        lp = self._local_path(obj_key)
        n = write_parquet_zstd(rows, schema, lp)
        with open(lp, "rb") as f:
            raw = f.read()
        cc.stratus_put(obj_key, raw, content_type="application/octet-stream", headers_snapshot=headers_snapshot)

        payload = {
            "key_part": kp,
            "modulo": self.modulo,
            "tabla": tabla,
            "particion": str(particion),
            "object_key": obj_key,
            "version": new_ver,
            "row_count": n,
            "meta_json": json.dumps(meta or {}, ensure_ascii=False)[:4000],
            "updated_at": ahora,
        }
        if ex and ex.get("ROWID"):
            cc.update_row("ws_manifest", {"ROWID": ex["ROWID"], **payload}, headers_snapshot=headers_snapshot)
            rid = str(ex["ROWID"])
        else:
            try:
                ins = cc.insert_row("ws_manifest", payload, headers_snapshot=headers_snapshot)
                rid = str((ins or {}).get("ROWID") or "")
            except Exception:
                # Si otro proceso insertó key_part en paralelo (unique key), re-leer y actualizar sin perder la escritura
                ex2 = self._fetch_manifest_row(kp, headers_snapshot=headers_snapshot)
                if not ex2 or not ex2.get("ROWID"):
                    raise
                payload["version"] = max(new_ver, ex2["version"] + 1)
                cc.update_row("ws_manifest", {"ROWID": ex2["ROWID"], **payload}, headers_snapshot=headers_snapshot)
                rid = str(ex2["ROWID"])

        with self._lock:
            self._state["entries"][kp] = {"ROWID": rid, **payload}

        if bump:
            self.bump_version(headers_snapshot=headers_snapshot)
            self._prune_local_tmp(headers_snapshot=headers_snapshot)
        return {"key_part": kp, "version": payload["version"], "rows": n, "object_key": obj_key}

    def delete_partition(self, tabla: str, particion: str, bump: bool = True, headers_snapshot=None) -> None:
        self.write_partition(tabla, particion, [], bump=bump, headers_snapshot=headers_snapshot)

    def alloc_ids(self, seq_name: str, count: int, headers_snapshot=None) -> int:
        """Reserva un bloque contiguo de `count` IDs enteros monotónicos en ws_manifest y retorna el primero."""
        if count <= 0:
            return 1
        lock_key = f"seq:{self.modulo}:{seq_name}"
        owner = uuid.uuid4().hex[:10]
        if not lj.acquire_lock(lock_key, owner, ttl_sec=60, headers_snapshot=headers_snapshot):
            time.sleep(0.3)
            if not lj.acquire_lock(lock_key, owner, ttl_sec=60, headers_snapshot=headers_snapshot):
                raise RuntimeError(f"No se pudo reservar secuencia {seq_name}")
        try:
            kp = self._make_key("__seq__", seq_name)
            rows = cc.zcql_query(
                f"SELECT ROWID, version FROM ws_manifest WHERE key_part={cc.zcql_escape(kp)} LIMIT 1",
                primary_table="ws_manifest",
                headers_snapshot=headers_snapshot,
            )
            cur = int(float(rows[0].get("version") or 0)) if rows else 0
            nxt = cur + count
            ahora = time.strftime("%Y-%m-%d %H:%M:%S")
            if rows:
                cc.update_row(
                    "ws_manifest",
                    {"ROWID": str(rows[0]["ROWID"]), "version": nxt, "updated_at": ahora},
                    headers_snapshot=headers_snapshot,
                )
            else:
                cc.insert_row(
                    "ws_manifest",
                    {
                        "key_part": kp,
                        "modulo": self.modulo,
                        "tabla": "__seq__",
                        "particion": seq_name,
                        "object_key": "",
                        "version": nxt,
                        "row_count": 0,
                        "meta_json": "{}",
                        "updated_at": ahora,
                    },
                    headers_snapshot=headers_snapshot,
                )
            return cur + 1
        finally:
            lj.release_lock(lock_key, owner, headers_snapshot=headers_snapshot)

    def set_sequence_floor(self, seq_name: str, floor_val: int, headers_snapshot=None) -> None:
        kp = self._make_key("__seq__", seq_name)
        rows = cc.zcql_query(
            f"SELECT ROWID, version FROM ws_manifest WHERE key_part={cc.zcql_escape(kp)} LIMIT 1",
            primary_table="ws_manifest",
            headers_snapshot=headers_snapshot,
        )
        cur = int(float(rows[0].get("version") or 0)) if rows else 0
        if floor_val <= cur:
            return
        ahora = time.strftime("%Y-%m-%d %H:%M:%S")
        if rows:
            cc.update_row("ws_manifest", {"ROWID": str(rows[0]["ROWID"]), "version": int(floor_val), "updated_at": ahora}, headers_snapshot=headers_snapshot)
        else:
            cc.insert_row(
                "ws_manifest",
                {
                    "key_part": kp, "modulo": self.modulo, "tabla": "__seq__", "particion": seq_name,
                    "object_key": "", "version": int(floor_val), "row_count": 0, "meta_json": "{}", "updated_at": ahora,
                },
                headers_snapshot=headers_snapshot,
            )

    def _prune_local_tmp(self, min_age_sec: int = 60, headers_snapshot=None) -> int:
        """Elimina de /tmp archivos Parquet obsoletos (> min_age_sec) no referenciados por el manifiesto."""
        entries = self.refresh_manifest(headers_snapshot=headers_snapshot)
        active = {os.path.normpath(self._local_path(e["object_key"])) for e in entries.values() if e["object_key"]}
        mod_root = os.path.join(lakehouse_tmp_root(), cc.lakehouse_prefix(), self.modulo)
        if not os.path.isdir(mod_root):
            return 0
        now = time.time()
        removed = 0
        for dirpath, _, files in os.walk(mod_root):
            for fn in files:
                if not fn.endswith(".parquet"):
                    continue
                fp = os.path.normpath(os.path.join(dirpath, fn))
                if fp in active:
                    continue
                try:
                    if (now - os.path.getmtime(fp)) >= min_age_sec:
                        os.remove(fp)
                        removed += 1
                except OSError:
                    pass
        return removed

    @staticmethod
    def _extract_key_epoch(object_key: str) -> Optional[float]:
        """Extrae el timestamp epoch embebido en nombres v<ver>_<epoch>_<hex>.parquet como respaldo para el GC."""
        m = re.search(r"/v\d+_(\d{10,13})_[0-9a-f]+\.parquet$", str(object_key or ""), flags=re.I)
        if not m:
            return None
        val = float(m.group(1))
        return val / 1000.0 if val > 1e11 else val

    def gc_stratus_obsoletos(self, min_age_sec: int = 900, headers_snapshot=None) -> int:
        """Elimina de Stratus versiones Parquet obsoletas con antigüedad confirmada >= min_age_sec (15 min por defecto)."""
        entries = self.refresh_manifest(force=True, headers_snapshot=headers_snapshot)
        active = {e["object_key"] for e in entries.values() if e["object_key"]}
        pref = f"{cc.lakehouse_prefix()}/{self.modulo}/"
        objs = cc.stratus_list(pref, headers_snapshot=headers_snapshot)
        now = time.time()
        to_del: List[str] = []
        for o in objs:
            k = o.get("key") or ""
            if not k.endswith(".parquet") or k in active:
                continue
            ts = o.get("last_modified_ts")
            if ts is None:
                ts = self._extract_key_epoch(k)
            if min_age_sec > 0 and (ts is None or (now - float(ts)) < min_age_sec):
                continue
            to_del.append(k)
        if not to_del:
            return 0
        return cc.stratus_delete_many(to_del, headers_snapshot=headers_snapshot)

    def stats(self, headers_snapshot=None) -> Dict[str, Any]:
        entries = self.refresh_manifest(headers_snapshot=headers_snapshot)
        by_tbl: Dict[str, Dict[str, Any]] = {}
        for e in entries.values():
            t = e["tabla"]
            if t == "__seq__":
                continue
            b = by_tbl.setdefault(t, {"particiones": 0, "filas": 0, "bytes_tmp": 0})
            b["particiones"] += 1
            b["filas"] += e["row_count"]
            lp = self._local_path(e["object_key"])
            if os.path.isfile(lp):
                b["bytes_tmp"] += os.path.getsize(lp)
        return {
            "modulo": self.modulo,
            "firma": self.firma_estado(headers_snapshot=headers_snapshot),
            "tablas_parquet": by_tbl,
            "total_bytes_tmp": sum(v["bytes_tmp"] for v in by_tbl.values()),
        }
