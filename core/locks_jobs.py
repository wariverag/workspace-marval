"""Locks distribuidos (di_locks) y seguimiento de trabajos asíncronos (di_jobs).

Reutilizable por todos los módulos del WorkSpace Lakehouse.
"""
import contextlib
import json
import os
import threading
import time
import uuid
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

from core import catalyst_client as cc


def parse_epoch(val: Any) -> int:
    """Convierte timestamps epoch numéricos o fechas 'YYYY-MM-DD HH:MM:SS' (compatibilidad legacy) a epoch entero."""
    if val is None or val == "":
        return 0
    if isinstance(val, (int, float)):
        return int(val)
    s = str(val).strip()
    if not s:
        return 0
    try:
        return int(float(s))
    except (ValueError, TypeError):
        pass
    try:
        iso = s[:-1] + "+00:00" if s.endswith("Z") else s
        return int(datetime.fromisoformat(iso).timestamp())
    except Exception:
        return 0


def lock_ttl_default() -> int:
    try:
        v = int(os.environ.get("MARVAL_LOCK_TTL", "180"))
    except ValueError:
        v = 180
    return max(60, v)


def job_stale_default() -> int:
    """Umbral en segundos tras el cual un job sin heartbeat se considera huérfano (MARVAL_JOB_STALE_SEC; defecto 300 s)."""
    try:
        v = int(os.environ.get("MARVAL_JOB_STALE_SEC", "300"))
    except ValueError:
        v = 300
    return max(120, v)


def _lock_rows(recurso_key: str, headers_snapshot=None) -> List[Dict[str, Any]]:
    return cc.zcql_query(
        f"SELECT ROWID, owner_job_id, expires_at FROM di_locks WHERE recurso_key={cc.zcql_escape(recurso_key)}",
        primary_table="di_locks",
        headers_snapshot=headers_snapshot,
    )


def _lock_owner_muerto(owner_job_id: str, headers_snapshot=None) -> bool:
    o = str(owner_job_id or "")
    if not o.startswith("job:"):
        return False
    jid = o[4:].strip()
    if not jid:
        return False
    try:
        j = get_job(jid, headers_snapshot=headers_snapshot)
        return (j is None) or (j.get("estado") in ("Error", "Completado"))
    except Exception:
        return False


def acquire_lock(recurso_key: str, owner_job_id: str, ttl_sec: Optional[int] = None, headers_snapshot=None) -> bool:
    ttl = lock_ttl_default() if ttl_sec is None else max(60, int(ttl_sec))
    now = int(time.time())
    exp = now + ttl
    existing = _lock_rows(recurso_key, headers_snapshot=headers_snapshot)
    expired_rids, active_other = [], False
    for r in existing:
        ex_exp = parse_epoch(r.get("expires_at"))
        ex_owner = str(r.get("owner_job_id") or "")
        if ex_exp <= now or (ex_owner != owner_job_id and _lock_owner_muerto(ex_owner, headers_snapshot)):
            expired_rids.append(r["ROWID"])
        elif ex_owner != owner_job_id:
            active_other = True
    if expired_rids:
        try:
            cc.delete_by_rowids("di_locks", expired_rids, headers_snapshot=headers_snapshot)
        except Exception:
            pass
    if active_other:
        return False

    own_rows = [r for r in existing if str(r.get("owner_job_id") or "") == owner_job_id and parse_epoch(r.get("expires_at")) > now]
    if own_rows:
        cc.update_row("di_locks", {"ROWID": str(own_rows[0]["ROWID"]), "expires_at": exp}, headers_snapshot=headers_snapshot)
        return True

    inserted = cc.insert_row(
        "di_locks",
        {"recurso_key": recurso_key, "owner_job_id": owner_job_id, "expires_at": exp},
        headers_snapshot=headers_snapshot,
    )
    my_rid = str((inserted or {}).get("ROWID") or "")
    after = [r for r in _lock_rows(recurso_key, headers_snapshot=headers_snapshot) if parse_epoch(r.get("expires_at")) > now]
    if not after:
        return True
    after.sort(key=lambda r: int(str(r.get("ROWID") or "0") or 0))
    winner = after[0]
    if str(winner.get("owner_job_id") or "") == owner_job_id:
        return True
    if my_rid:
        try:
            cc.delete_by_rowids("di_locks", [my_rid], headers_snapshot=headers_snapshot)
        except Exception:
            pass
    return False


def renew_lock(recurso_key: str, owner_job_id: str, ttl_sec: Optional[int] = None, headers_snapshot=None) -> Optional[bool]:
    ttl = lock_ttl_default() if ttl_sec is None else max(60, int(ttl_sec))
    try:
        rows = _lock_rows(recurso_key, headers_snapshot=headers_snapshot)
        own = [r for r in rows if str(r.get("owner_job_id") or "") == owner_job_id]
        if not own:
            return False
        cc.update_row("di_locks", {"ROWID": str(own[0]["ROWID"]), "expires_at": int(time.time()) + ttl}, headers_snapshot=headers_snapshot)
        return True
    except Exception:
        return None


def release_lock(recurso_key: str, owner_job_id: str, headers_snapshot=None) -> None:
    try:
        rows = _lock_rows(recurso_key, headers_snapshot=headers_snapshot)
        rids = [r["ROWID"] for r in rows if str(r.get("owner_job_id") or "") == owner_job_id]
        if rids:
            cc.delete_by_rowids("di_locks", rids, headers_snapshot=headers_snapshot)
    except Exception:
        pass


def list_active_locks(headers_snapshot=None) -> List[Dict[str, Any]]:
    now = int(time.time())
    rows = cc.zcql_fetch_all("di_locks", "*", headers_snapshot=headers_snapshot)
    return [r for r in rows if int(float(r.get("expires_at") or 0)) > now]


def force_release_lock(recurso_key: str, headers_snapshot=None) -> int:
    return cc.delete_where("di_locks", f"recurso_key={cc.zcql_escape(recurso_key)}", headers_snapshot=headers_snapshot)


class LockHeartbeater:
    """Context manager que renueva periódicamente un lock en di_locks mientras dura un job largo."""

    def __init__(self, recurso_key: str, owner_job_id: str, ttl_sec: Optional[int] = None, headers_snapshot=None):
        self.recurso_key = recurso_key
        self.owner_job_id = owner_job_id
        self.ttl_sec = lock_ttl_default() if ttl_sec is None else max(60, int(ttl_sec))
        self.headers_snapshot = headers_snapshot or cc.capture_request_headers()
        self._stop = threading.Event()
        self._lost = threading.Event()
        self._thread: Optional[threading.Thread] = None

    @property
    def lost(self) -> bool:
        return self._lost.is_set()

    def __enter__(self):
        interval = max(15.0, self.ttl_sec / 3.0)

        def _beat():
            cc.ensure_thread_app(self.headers_snapshot)
            while not self._stop.wait(interval):
                res = renew_lock(self.recurso_key, self.owner_job_id, self.ttl_sec, headers_snapshot=self.headers_snapshot)
                if res is False:
                    self._lost.set()
                    break

        self._thread = threading.Thread(target=_beat, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *_exc):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)


@contextlib.contextmanager
def with_lock(
    recurso_key: str,
    owner_job_id: Optional[str] = None,
    ttl_sec: Optional[int] = None,
    wait_sec: float = 0.0,
    busy_msg: str = "",
    headers_snapshot=None,
):
    """Context manager estándar: adquiere lock distribuido (con espera opcional), mantiene heartbeat y libera al salir."""
    hs = headers_snapshot or cc.capture_request_headers()
    owner = str(owner_job_id or "").strip() or uuid.uuid4().hex[:12]
    deadline = time.monotonic() + max(0.0, float(wait_sec or 0.0))
    acquired = acquire_lock(recurso_key, owner, ttl_sec=ttl_sec, headers_snapshot=hs)
    while not acquired and time.monotonic() < deadline:
        time.sleep(0.2)
        acquired = acquire_lock(recurso_key, owner, ttl_sec=ttl_sec, headers_snapshot=hs)
    if not acquired:
        raise ValueError(busy_msg or f"El recurso '{recurso_key}' está siendo modificado por otro proceso. Intente en unos segundos.")
    try:
        with LockHeartbeater(recurso_key, owner, ttl_sec=ttl_sec, headers_snapshot=hs) as hb:
            yield hb
    finally:
        release_lock(recurso_key, owner, headers_snapshot=hs)


# ------------------------------------------------------------------ Jobs asíncronos (di_jobs)
def create_job(tipo: str, usuario: str, headers_snapshot=None) -> str:
    jid = uuid.uuid4().hex[:16]
    cc.insert_row(
        "di_jobs",
        {
            "job_id": jid,
            "tipo": tipo,
            "estado": "En proceso",
            "progreso": 0,
            "resultado_json": "{}",
            "error": "",
            "usuario": usuario or "",
            "updated_at": str(int(time.time())),
        },
        headers_snapshot=headers_snapshot,
    )
    return jid


def update_job(
    job_id: str,
    estado: Optional[str] = None,
    progreso: Optional[int] = None,
    resultado: Any = None,
    error: Optional[str] = None,
    headers_snapshot=None,
) -> None:
    rows = cc.zcql_query(f"SELECT ROWID FROM di_jobs WHERE job_id={cc.zcql_escape(job_id)} LIMIT 1", primary_table="di_jobs", headers_snapshot=headers_snapshot)
    if not rows:
        return
    upd: Dict[str, Any] = {"ROWID": str(rows[0]["ROWID"]), "updated_at": str(int(time.time()))}
    if estado is not None:
        upd["estado"] = estado
    if progreso is not None:
        upd["progreso"] = max(0, min(100, int(progreso)))
    if resultado is not None:
        upd["resultado_json"] = json.dumps(resultado, ensure_ascii=False, default=str)[:9500]
    if error is not None:
        upd["error"] = str(error)[:1000]
    cc.update_row("di_jobs", upd, headers_snapshot=headers_snapshot)


def _norm_job(r: Dict[str, Any]) -> Dict[str, Any]:
    try:
        res = json.loads(r.get("resultado_json") or "{}")
    except Exception:
        res = {}
    return {
        "job_id": str(r.get("job_id") or ""),
        "tipo": str(r.get("tipo") or ""),
        "estado": str(r.get("estado") or ""),
        "progreso": int(float(r.get("progreso") or 0)),
        "resultado": res,
        "error": str(r.get("error") or ""),
        "usuario": str(r.get("usuario") or ""),
        "updated_at": parse_epoch(r.get("updated_at")),
    }


def get_job(job_id: str, stale_sec: Optional[int] = None, headers_snapshot=None) -> Optional[Dict[str, Any]]:
    stale = job_stale_default() if stale_sec is None else max(1, int(stale_sec))
    rows = cc.zcql_query(f"SELECT * FROM di_jobs WHERE job_id={cc.zcql_escape(job_id)} LIMIT 1", primary_table="di_jobs", headers_snapshot=headers_snapshot)
    if not rows:
        return None
    j = _norm_job(rows[0])
    if j["estado"] == "En proceso" and j["updated_at"] and (int(time.time()) - j["updated_at"]) > stale:
        msg = "El proceso dejó de responder (instancia reiniciada o tiempo agotado)."
        update_job(job_id, estado="Error", error=msg, headers_snapshot=headers_snapshot)
        j["estado"] = "Error"
        j["error"] = msg
    return j


def get_active_job(tipo: str, stale_sec: Optional[int] = None, headers_snapshot=None) -> Optional[Dict[str, Any]]:
    stale = job_stale_default() if stale_sec is None else max(1, int(stale_sec))
    rows = cc.zcql_query(
        f"SELECT * FROM di_jobs WHERE tipo={cc.zcql_escape(tipo)} AND estado='En proceso' ORDER BY ROWID DESC LIMIT 5",
        primary_table="di_jobs",
        headers_snapshot=headers_snapshot,
    )
    now = int(time.time())
    for r in rows:
        j = _norm_job(r)
        if j["updated_at"] and (now - j["updated_at"]) > stale:
            update_job(j["job_id"], estado="Error", error="Proceso huérfano limpiado automáticamente", headers_snapshot=headers_snapshot)
            continue
        return j
    return None


def lanzar_job_async(
    tipo: str,
    usuario: str,
    work_fn: Callable[[Callable[..., None]], Any],
    err_prefix: str,
    on_done: Optional[Callable[[], None]] = None,
) -> str:
    """Lanza un trabajo largo en segundo plano con heartbeat, progreso y propagación de cabeceras Catalyst."""
    headers_snap = cc.capture_request_headers()
    jid = create_job(tipo, usuario, headers_snapshot=headers_snap)

    def _run():
        cc.ensure_thread_app(headers_snap)
        hb_stop = threading.Event()
        job_lock = threading.Lock()
        estado_prog = {"pct": 0, "res": {"etapa": "Iniciando…"}}

        def _progress(pct: int, etapa: str = "", extra: Optional[Dict[str, Any]] = None):
            with job_lock:
                estado_prog["pct"] = max(0, min(99, int(pct)))
                payload = dict(extra or {})
                if etapa:
                    payload["etapa"] = etapa
                estado_prog["res"] = payload
                try:
                    update_job(jid, progreso=estado_prog["pct"], resultado=payload, headers_snapshot=headers_snap)
                except Exception:
                    pass

        _progress.job_id = jid  # type: ignore[attr-defined]

        def _hb():
            cc.ensure_thread_app(headers_snap)
            while not hb_stop.wait(25.0):
                with job_lock:
                    try:
                        update_job(jid, progreso=estado_prog["pct"], resultado=estado_prog["res"], headers_snapshot=headers_snap)
                    except Exception:
                        pass

        hb_th = threading.Thread(target=_hb, daemon=True)
        hb_th.start()
        try:
            res = work_fn(_progress)
            hb_stop.set()
            with job_lock:
                update_job(jid, estado="Completado", progreso=100, resultado=res or {"ok": True}, headers_snapshot=headers_snap)
            if on_done:
                try:
                    on_done()
                except Exception:
                    pass
        except Exception as exc:
            hb_stop.set()
            with job_lock:
                update_job(jid, estado="Error", error=f"{err_prefix}: {exc}", headers_snapshot=headers_snap)

    threading.Thread(target=_run, daemon=True).start()
    return jid
