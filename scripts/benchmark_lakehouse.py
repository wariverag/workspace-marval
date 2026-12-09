"""Benchmark local integral del Catalyst Lakehouse sobre dian.db real.

Mide (en directorio temporal aislado, sin modificar el archivo fuente):
1. Migración dian.db → Parquet ZSTD, desglose de archivos/buckets y reducción de almacenamiento.
2. Operaciones analíticas y motor de conciliación (`tablero`, `conciliaciones`, `detalle_compania`,
   `ejecutar`, `balance_prueba`, `conciliacion_fe`, `gestion_nf`).
3. Llamadas `cache_get` en `tablero()` caliente (validando TTL de `ds_version`).
4. Latencia y compresión HTTP `GET /api/dian?async=1` (`Accept-Encoding: gzip`, miss vs hit caché L1).
5. Concurrencia de 8 hilos Waitress sobre la raíz DuckDB compartida (`384MB` global).
6. Huella real de memoria (`rss_mb`) en cada fase para evaluar viabilidad de `1024 MB` en AppSail.
"""
import argparse
import gzip
import os
import shutil
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

DB_CANDIDATES = [
    os.path.join(ROOT, "datos", "dian", "dian.db"),
    os.path.abspath(os.path.join(ROOT, "..", "WorkSpace_DIAN_Prueba", "datos", "dian", "dian.db")),
]


def _resolver_db(custom_path: str = "") -> str:
    if custom_path:
        p = os.path.abspath(custom_path)
        if os.path.isfile(p):
            return p
        raise SystemExit(f"No se encontró la base indicada: {p}")
    for p in DB_CANDIDATES:
        if os.path.isfile(p):
            return p
    raise SystemExit("No se encontró dian.db en ninguna ruta esperada.")


def main():
    parser = argparse.ArgumentParser(description="Benchmark local del Catalyst Lakehouse")
    parser.add_argument("--db", default="", help="Ruta opcional a un archivo dian.db")
    args = parser.parse_args()
    db_src = _resolver_db(args.db)

    tmp_dir = tempfile.mkdtemp(prefix="lh_bench_")
    rss_marks = []
    try:
        os.environ["MARVAL_LAKEHOUSE_MODE"] = "local"
        os.environ["MARVAL_LOCAL_DATA_DIR"] = tmp_dir
        os.environ["MARVAL_LAKEHOUSE_TMP"] = os.path.join(tmp_dir, "tmp_cache")
        os.environ.setdefault("MARVAL_DUCKDB_MEM", "384MB")
        os.environ.setdefault("MARVAL_DUCKDB_THREADS", "2")
        os.environ.setdefault("MARVAL_DS_VER_TTL", "2")
        os.environ.setdefault("MARVAL_RES_MOV_BUCKETS", "8")
        os.environ["MARVAL_PERF"] = "1"

        from config import auth
        from core import catalyst_client as cc
        from core import lakehouse as lh_mod
        from modulos.dian import ingresos as dim
        from modulos.dian import migrador as mig
        from modulos.dian.schema import LH
        from routes import dian_bp

        auth.ARCHIVO = os.path.join(tmp_dir, "usuarios.json")
        cc.reset_local_store()
        lh_mod.reset_duckdb_root()
        LH.invalidate_local()
        dian_bp.clear_tablero_cache()

        def _mark_rss(etapa: str):
            val = cc.rss_mb()
            rss_marks.append((etapa, val))
            return val

        _mark_rss("arranque")

        db_mb = os.path.getsize(db_src) / 1048576.0
        print(f"Origen SQLite : {db_src} ({db_mb:.2f} MB)")
        res = mig.migrar_desde_sqlite(db_src, usuario="bench")
        cuadre = mig.cuadrar_contra_sqlite(db_src)
        st = res["lakehouse"]
        bytes_pq = st["total_bytes_tmp"]
        pq_mb = bytes_pq / 1048576.0
        tot_parts = sum(v["particiones"] for v in st["tablas_parquet"].values())
        tot_rows = sum(v["filas"] for v in st["tablas_parquet"].values())
        ahorro_pct = (1.0 - pq_mb / db_mb) * 100.0 if db_mb > 0 else 0.0

        print(
            f"Migración     : {res['elapsed_ms']:.0f} ms | Parquet ZSTD: {pq_mb:.2f} MB "
            f"(-{ahorro_pct:.1f} %) | {tot_parts} archivos | {tot_rows:,} filas | Cuadre OK: {cuadre['ok']}"
        )
        print("\n--- Desglose Parquet ZSTD ---")
        for tbl, info in sorted(st["tablas_parquet"].items()):
            print(
                f"  {tbl:18s}: {info['particiones']:3d} archivos | "
                f"{info['filas']:7d} filas | {info['bytes_tmp'] / 1024.0:7.1f} KB"
            )
        _mark_rss("post_migracion")

        top_comps = LH.query_tuples(
            "SELECT compania, COUNT(*) AS n FROM di_res_mov GROUP BY compania ORDER BY n DESC LIMIT 2",
            tablas=["di_res_mov"],
        )
        c_top1 = top_comps[0][0] if top_comps else "890205645"
        n_top1 = int(top_comps[0][1]) if top_comps else 0
        c_top2 = top_comps[1][0] if len(top_comps) > 1 else ""
        n_top2 = int(top_comps[1][1]) if len(top_comps) > 1 else 0

        def _medir(nombre, fn):
            t0 = time.perf_counter()
            r = fn()
            dt = (time.perf_counter() - t0) * 1000.0
            print(f"  {nombre:42s}: {dt:7.1f} ms")
            return r

        print("\n--- Tiempos de operaciones principales ---")
        _medir("tablero(mes=ultimo) [frio]", lambda: dim.tablero())

        # Medir cache_get en tablero caliente tras expirar ventana TTL de 2 s
        with LH._lock:
            LH._state["fetched_at"] = 0.0
            LH._state["ds_ver_at"] = 0.0
        cg_calls = []
        orig_cg = cc.cache_get
        with patch.object(cc, "cache_get", side_effect=lambda k, **kw: (cg_calls.append(k), orig_cg(k, **kw))[1]):
            _medir("tablero(mes=ultimo) [warm tras TTL]", lambda: dim.tablero())
        ds_cg = sum(1 for k in cg_calls if k.endswith(":ds_ver"))
        lh_cg = sum(1 for k in cg_calls if k.endswith(":ver"))
        print(f"    -> cache_get en tablero warm: total={len(cg_calls)} (ds_ver={ds_cg}, lh_ver={lh_cg})")

        _medir("conciliaciones(mes=ultimo)", lambda: dim.conciliaciones())
        _medir("conciliaciones(mes='*')", lambda: dim.conciliaciones("*"))
        _medir(f"detalle_compania('{c_top1}') [{n_top1} movs]", lambda: dim.detalle_compania(c_top1))
        if c_top2:
            _medir(f"detalle_compania('{c_top2}') [{n_top2} movs]", lambda: dim.detalle_compania(c_top2))
        _medir(f"ejecutar(['{c_top1}']) [{n_top1} movs]", lambda: dim.ejecutar([c_top1], "bench"))
        _mark_rss("post_ejecutar")
        _medir("balance_prueba()", lambda: dim.balance_prueba())
        _medir(f"conciliacion_fe('{c_top1}')", lambda: dim.conciliacion_fe(c_top1))
        _medir("gestion_nf()", lambda: dim.gestion_nf())

        # HTTP GET /api/dian?async=1 con gzip (miss vs hit L1)
        print("\n--- HTTP GET /api/dian?async=1 (Caché L1 gzip) ---")
        auth.guardar_usuario("admin", "Admin", "admin", {}, True, "clave123")
        from app import app
        client = app.test_client()
        with client.session_transaction() as sess:
            sess["usuario"] = "admin"
            sess["dia"] = time.strftime("%Y-%m-%d")

        t0 = time.perf_counter()
        r_miss = client.get("/api/dian?async=1", headers={"Accept-Encoding": "gzip"})
        dt_miss = (time.perf_counter() - t0) * 1000.0
        assert r_miss.status_code == 200 and r_miss.headers.get("Content-Encoding") == "gzip"
        raw_kb = len(gzip.decompress(r_miss.data)) / 1024.0
        gz_kb = len(r_miss.data) / 1024.0
        red_pct = (1.0 - gz_kb / raw_kb) * 100.0 if raw_kb > 0 else 0.0

        t1 = time.perf_counter()
        r_hit = client.get("/api/dian?async=1", headers={"Accept-Encoding": "gzip"})
        dt_hit = (time.perf_counter() - t1) * 1000.0
        assert r_hit.status_code == 200 and r_hit.data == r_miss.data
        print(
            f"  GET /api/dian gzip : miss={dt_miss:6.1f} ms | hit={dt_hit:5.2f} ms | "
            f"{raw_kb:.1f} KB -> {gz_kb:.1f} KB (-{red_pct:.1f} %)"
        )

        # Concurrencia 8 hilos sobre instancia raíz DuckDB compartida
        print("\n--- Concurrencia (8 hilos Waitress sobre DuckDB raíz compartida) ---")
        t0 = time.perf_counter()
        root_ids = set()

        def _conc_worker(_):
            try:
                con = lh_mod.get_duckdb()
                root_ids.add(id(lh_mod._DUCK_ROOT))
                out = dim.conciliaciones("*")
                assert len(out["conciliaciones"]) >= 1
                return str(con.execute("SELECT current_setting('memory_limit')").fetchone()[0])
            finally:
                lh_mod.close_thread_duckdb()

        with ThreadPoolExecutor(max_workers=8) as pool:
            mems = list(pool.map(_conc_worker, range(8)))
        print(
            f"  8x conciliaciones('*') paralelo : {(time.perf_counter() - t0) * 1000.0:7.1f} ms | "
            f"raíces DuckDB={len(root_ids)} | memory_limit={mems[0]}"
        )
        _mark_rss("post_8_hilos")

        peak_rss = max((v for _, v in rss_marks), default=0.0)
        print("\n--- Huella de memoria (rss_mb) ---")
        for etapa, val in rss_marks:
            print(f"  {etapa:20s}: {val:6.1f} MB")
        print(f"  PICO OBSERVADO      : {peak_rss:6.1f} MB (criterio recorte 1024 MB: < 700 MB)")
        print(f"\nContadores locales totales: {cc.perf_snapshot()}")
    finally:
        try:
            from core import lakehouse as lh_mod
            lh_mod.reset_duckdb_root()
        except Exception:
            pass
        shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
