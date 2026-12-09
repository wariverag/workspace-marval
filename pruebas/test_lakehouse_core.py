"""Pruebas unitarias del motor genérico Lakehouse (core/lakehouse.py, core/locks_jobs.py, core/catalyst_client.py)."""
import os
import shutil
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from core import catalyst_client as cc
from core import lakehouse as lh_mod
from core import locks_jobs as lj


class TestLakehouseCore(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="lh_core_test_")
        self._old_env = {k: os.environ.get(k) for k in ("MARVAL_LAKEHOUSE_MODE", "MARVAL_LOCAL_DATA_DIR", "MARVAL_LAKEHOUSE_TMP")}
        os.environ["MARVAL_LAKEHOUSE_MODE"] = "local"
        os.environ["MARVAL_LOCAL_DATA_DIR"] = self.tmp
        os.environ["MARVAL_LAKEHOUSE_TMP"] = os.path.join(self.tmp, "tmp_cache")
        cc.reset_local_store()
        lh_mod.close_thread_duckdb()
        self.lh = lh_mod.LakehouseManager(
            "testmod",
            {
                "t_hechos": [("id", "BIGINT"), ("compania", "VARCHAR"), ("valor", "DOUBLE"), ("texto", "VARCHAR")],
            },
        )

    def tearDown(self):
        lh_mod.close_thread_duckdb()
        cc.reset_local_store()
        for k, v in self._old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_write_read_version_and_delete_partition(self):
        # Lectura en vacío devuelve vista tipada con 0 filas
        empty = self.lh.query_dicts("SELECT * FROM t_hechos", tablas=["t_hechos"])
        self.assertEqual(empty, [])

        r1 = self.lh.write_partition(
            "t_hechos",
            "C1",
            [
                {"id": 1, "compania": "C1", "valor": 100.5, "texto": "uno"},
                {"id": 2, "compania": "C1", "valor": 200.25, "texto": "dos"},
            ],
        )
        self.assertEqual(r1["version"], 1)
        self.assertEqual(r1["rows"], 2)

        r2 = self.lh.write_partition(
            "t_hechos",
            "C2",
            [{"id": 3, "compania": "C2", "valor": 50.0, "texto": "tres"}],
        )
        self.assertEqual(r2["version"], 1)

        tot = self.lh.query_tuples("SELECT COUNT(*), SUM(valor) FROM t_hechos", tablas=["t_hechos"])[0]
        self.assertEqual(tot[0], 3)
        self.assertAlmostEqual(tot[1], 350.75, places=2)

        # Podado de partición
        only_c1 = self.lh.query_dicts(
            "SELECT * FROM t_hechos ORDER BY id",
            tablas=["t_hechos"],
            particiones_por_tabla={"t_hechos": ["C1"]},
        )
        self.assertEqual(len(only_c1), 2)

        # Sobrescritura atómica v2 en C1
        r1_v2 = self.lh.write_partition(
            "t_hechos",
            "C1",
            [{"id": 10, "compania": "C1", "valor": 999.0, "texto": "nuevo"}],
        )
        self.assertEqual(r1_v2["version"], 2)
        tot2 = self.lh.query_tuples("SELECT COUNT(*), SUM(valor) FROM t_hechos", tablas=["t_hechos"])[0]
        self.assertEqual(tot2[0], 2)
        self.assertAlmostEqual(tot2[1], 1049.0, places=2)

        # Borrado de partición
        self.lh.delete_partition("t_hechos", "C2")
        tot3 = self.lh.query_tuples("SELECT COUNT(*), SUM(valor) FROM t_hechos", tablas=["t_hechos"])[0]
        self.assertEqual(tot3[0], 1)
        self.assertAlmostEqual(tot3[1], 999.0, places=2)

    def test_alloc_ids_and_sequence_floor(self):
        a1 = self.lh.alloc_ids("aux_id", 5)
        self.assertEqual(a1, 1)
        a2 = self.lh.alloc_ids("aux_id", 3)
        self.assertEqual(a2, 6)
        self.lh.set_sequence_floor("aux_id", 100)
        a3 = self.lh.alloc_ids("aux_id", 2)
        self.assertEqual(a3, 101)
        # Floor menor al actual no retrocede
        self.lh.set_sequence_floor("aux_id", 50)
        a4 = self.lh.alloc_ids("aux_id", 1)
        self.assertEqual(a4, 103)

    def test_cold_container_cache_miss_sync_from_stratus(self):
        self.lh.write_partition("t_hechos", "C1", [{"id": 1, "compania": "C1", "valor": 42.5, "texto": "cold"}])
        # Simular reinicio de instancia AppSail: borrar caché y /tmp local, conservar Stratus y ws_manifest
        cc.cache_delete(self.lh._cache_key())
        shutil.rmtree(os.environ["MARVAL_LAKEHOUSE_TMP"], ignore_errors=True)
        lh_mod.close_thread_duckdb()

        lh2 = lh_mod.LakehouseManager("testmod", self.lh.parquet_schemas)
        rows = lh2.query_dicts("SELECT * FROM t_hechos", tablas=["t_hechos"])
        self.assertEqual(len(rows), 1)
        self.assertAlmostEqual(rows[0]["valor"], 42.5, places=2)
        self.assertIsNotNone(cc.cache_get(lh2._cache_key()))

    def test_multithread_duckdb_8_workers_with_small_tables(self):
        self.lh.write_partition(
            "t_hechos",
            "C1",
            [{"id": i, "compania": "C1", "valor": float(i * 10), "texto": f"t{i}"} for i in range(1, 51)],
        )
        small = {
            "cat_x": (
                [{"compania": "C1", "nombre": "MARVAL"}],
                [("compania", "VARCHAR"), ("nombre", "VARCHAR")],
            )
        }

        def _worker(idx):
            res = self.lh.query_tuples(
                "SELECT c.nombre, COUNT(*), SUM(h.valor) FROM t_hechos h JOIN cat_x c ON c.compania=h.compania GROUP BY c.nombre",
                tablas=["t_hechos"],
                small_tables=small,
            )
            return res[0]

        with ThreadPoolExecutor(max_workers=8) as pool:
            outs = list(pool.map(_worker, range(16)))
        for nom, cnt, sm in outs:
            self.assertEqual(nom, "MARVAL")
            self.assertEqual(cnt, 50)
            self.assertAlmostEqual(sm, 12750.0, places=2)

    def test_prune_local_tmp_and_gc_stratus(self):
        r1 = self.lh.write_partition("t_hechos", "C1", [{"id": 1, "compania": "C1", "valor": 1.0, "texto": "v1"}])
        r2 = self.lh.write_partition("t_hechos", "C1", [{"id": 2, "compania": "C1", "valor": 2.0, "texto": "v2"}])
        self.assertNotEqual(r1["object_key"], r2["object_key"])

        lp1 = self.lh._local_path(r1["object_key"])
        lp2 = self.lh._local_path(r2["object_key"])
        st1 = os.path.join(cc._local_stratus_dir(), r1["object_key"].replace("/", os.sep))
        st2 = os.path.join(cc._local_stratus_dir(), r2["object_key"].replace("/", os.sep))

        # Envejecer v1 (2000s atrás) para que sea elegible de poda local y GC diferido en Stratus
        old_ts = time.time() - 2000
        if os.path.isfile(lp1):
            os.utime(lp1, (old_ts, old_ts))
        os.utime(st1, (old_ts, old_ts))

        pruned = self.lh._prune_local_tmp(min_age_sec=60)
        self.assertGreaterEqual(pruned, 1)
        self.assertFalse(os.path.isfile(lp1))
        self.assertTrue(os.path.isfile(lp2))

        gc_cnt = self.lh.gc_stratus_obsoletos(min_age_sec=900)
        self.assertEqual(gc_cnt, 1)
        self.assertFalse(os.path.isfile(st1))
        self.assertTrue(os.path.isfile(st2))

    def test_locks_and_jobs_lifecycle(self):
        self.assertTrue(lj.acquire_lock("ejecutar:001", "ownerA", ttl_sec=60))
        self.assertFalse(lj.acquire_lock("ejecutar:001", "ownerB", ttl_sec=60))
        self.assertTrue(lj.renew_lock("ejecutar:001", "ownerA", ttl_sec=120))
        self.assertEqual(len(lj.list_active_locks()), 1)
        lj.release_lock("ejecutar:001", "ownerA")
        self.assertTrue(lj.acquire_lock("ejecutar:001", "ownerB", ttl_sec=60))
        lj.force_release_lock("ejecutar:001")
        self.assertEqual(len(lj.list_active_locks()), 0)

        jid = lj.create_job("ejecutar", "qa")
        act = lj.get_active_job("ejecutar")
        self.assertIsNotNone(act)
        self.assertEqual(act["job_id"], jid)
        lj.update_job(jid, estado="Completado", progreso=100, resultado={"ok": True, "etapa": "Listo"})
        j = lj.get_job(jid)
        self.assertEqual(j["estado"], "Completado")
        self.assertEqual(j["progreso"], 100)
        self.assertIsNone(lj.get_active_job("ejecutar"))

    def test_ds_retry_on_429(self):
        intentos = {"n": 0}

        def _flaky():
            intentos["n"] += 1
            if intentos["n"] < 3:
                raise RuntimeError("429 TOO_MANY_REQUESTS Concurrency limit reached")
            return "ok"

        res = cc._with_retry(_flaky, retries=4, delay=0.01)
        self.assertEqual(res, "ok")
        self.assertEqual(intentos["n"], 3)


if __name__ == "__main__":
    unittest.main()
