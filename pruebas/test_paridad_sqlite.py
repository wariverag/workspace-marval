"""Prueba dorada de paridad numérica ($0.00): WorkSpace_DIAN_Lakehouse vs ingresos_sqlite.py sobre dian.db real (203.707 filas).

Garantiza que la migración a Catalyst Lakehouse (Parquet ZSTD + DuckDB + Data Store ligero) produce resultados
numéricamente idénticos al motor original SQLite en:
- Cuadre de conteos y sumas base
- Tablero (KPIs y detalle por cuenta)
- Conciliaciones (último mes y todos los meses '*')
- Detalle de compañía (890205645)
- Balance de prueba
- Conciliación fiscal FE
- Gestión de No facturados (incluyendo histórico di_gestion_base.parquet)
- Re-ejecución del conciliador motor.ejecutar() sobre MARVAL S.A.S. (890205645)
"""
import importlib.util
import os
import shutil
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ORIG_ROOT = os.path.abspath(os.path.join(ROOT, "..", "WorkSpace_DIAN_Prueba"))
_DB_LOCAL = os.path.join(ROOT, "datos", "dian", "dian.db")
DB_ORIG = _DB_LOCAL if os.path.isfile(_DB_LOCAL) else os.path.join(ORIG_ROOT, "datos", "dian", "dian.db")
SQLITE_MOD_PATH = os.path.join(ORIG_ROOT, "modulos", "dian", "ingresos_sqlite.py")

if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from core import catalyst_client as cc
from core import lakehouse as lh_mod
from modulos.dian import catalogos as cat
from modulos.dian import gestion as gest
from modulos.dian import ingresos as lh_dim
from modulos.dian import migrador as mig
from modulos.dian.schema import LH


def _load_sqlite_reference(db_copy_path: str):
    """Carga ingresos_sqlite.py del repositorio original en un módulo aislado apuntando a una copia temporal de dian.db."""
    db_mod_path = os.path.join(ORIG_ROOT, "modulos", "dian", "db.py")
    if "modulos.dian.db" not in sys.modules:
        spec_db = importlib.util.spec_from_file_location("modulos.dian.db", db_mod_path)
        mod_db = importlib.util.module_from_spec(spec_db)
        sys.modules["modulos.dian.db"] = mod_db
        spec_db.loader.exec_module(mod_db)
    spec = importlib.util.spec_from_file_location("_ref_ingresos_sqlite", SQLITE_MOD_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod.DB = db_copy_path
    return mod


@unittest.skipUnless(os.path.isfile(DB_ORIG) and os.path.isfile(SQLITE_MOD_PATH), "No se encontró dian.db o ingresos_sqlite.py original")
class TestParidadSqliteReal(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="lh_paridad_test_")
        cls._old_env = {k: os.environ.get(k) for k in ("MARVAL_LAKEHOUSE_MODE", "MARVAL_LOCAL_DATA_DIR", "MARVAL_LAKEHOUSE_TMP")}
        os.environ["MARVAL_LAKEHOUSE_MODE"] = "local"
        os.environ["MARVAL_LOCAL_DATA_DIR"] = os.path.join(cls.tmp, "lh_data")
        os.environ["MARVAL_LAKEHOUSE_TMP"] = os.path.join(cls.tmp, "lh_tmp")
        cc.reset_local_store()
        lh_mod.close_thread_duckdb()
        LH.invalidate_local()
        cat.invalidar_catalogos()
        gest.invalidar_gestion()
        cat.reset_seeded()

        # Copia de trabajo de dian.db (nunca mutar el archivo original)
        cls.db_copy = os.path.join(cls.tmp, "dian_ref.db")
        shutil.copy2(DB_ORIG, cls.db_copy)
        cls.sq = _load_sqlite_reference(cls.db_copy)

        # Migrar dian.db hacia Lakehouse local
        cls.mig_res = mig.migrar_desde_sqlite(cls.db_copy)

    @classmethod
    def tearDownClass(cls):
        lh_mod.close_thread_duckdb()
        cc.reset_local_store()
        LH.invalidate_local()
        cat.invalidar_catalogos()
        gest.invalidar_gestion()
        cat.reset_seeded()
        for k, v in cls._old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_01_cuadre_base(self):
        cuadre = mig.cuadrar_contra_sqlite(self.db_copy)
        self.assertTrue(cuadre["ok"], f"Descuadre base: {cuadre}")

    def test_02_paridad_tablero(self):
        t_sq = self.sq.tablero()
        t_lh = lh_dim.tablero()
        self.assertEqual(t_lh["mes"], t_sq["mes"])
        self.assertEqual(t_lh["meses"], t_sq["meses"])
        k_sq, k_lh = t_sq["kpi"], t_lh["kpi"]
        for k in ("ingresos", "dian", "diferencia", "facturado", "no_facturado", "sin_ejecutar", "anulado", "dif_dian", "por_conciliar"):
            self.assertAlmostEqual(float(k_lh[k]), float(k_sq[k]), places=2, msg=f"Tablero KPI {k}: sq={k_sq[k]} lh={k_lh[k]}")
        for k in ("n_dian", "n_notas", "n_no_facturado", "n_diferencia", "n_facturas_pend", "sin_libros"):
            self.assertEqual(int(k_lh[k]), int(k_sq[k]), f"Tablero conteo {k}: sq={k_sq[k]} lh={k_lh[k]}")
        self.assertEqual(t_lh["n_pendientes"], t_sq["n_pendientes"])

    def test_03_paridad_conciliaciones(self):
        for mes in ("", "*"):
            c_sq = self.sq.conciliaciones(mes)
            c_lh = lh_dim.conciliaciones(mes)
            self.assertEqual(len(c_lh["conciliaciones"]), len(c_sq["conciliaciones"]), f"mes={mes}")
            by_sq = {x["compania"]: x for x in c_sq["conciliaciones"]}
            by_lh = {x["compania"]: x for x in c_lh["conciliaciones"]}
            self.assertEqual(set(by_lh.keys()), set(by_sq.keys()))
            for comp, r_sq in by_sq.items():
                r_lh = by_lh[comp]
                for k in ("valor_dian", "libros", "no_facturado", "diferencia", "dif_total", "valor_pend", "valor_sin"):
                    self.assertAlmostEqual(
                        float(r_lh.get(k) or 0),
                        float(r_sq.get(k) or 0),
                        places=2,
                        msg=f"conciliaciones(mes={mes}) comp={comp} {k}: sq={r_sq.get(k)} lh={r_lh.get(k)}",
                    )
                for k in ("facturas", "movimientos", "conc_facturas", "conc_mov", "pendientes", "sin_factura", "n_no_facturado"):
                    self.assertEqual(int(r_lh.get(k) or 0), int(r_sq.get(k) or 0), f"comp={comp} {k}")

    def test_04_paridad_detalle_compania(self):
        d_sq = self.sq.detalle_compania("890205645")
        d_lh = lh_dim.detalle_compania("890205645")
        self.assertEqual(len(d_lh["facturas"]), len(d_sq["facturas"]))
        self.assertEqual(len(d_lh["movimientos"]), len(d_sq["movimientos"]))
        self.assertEqual(d_lh["diag"]["dian"], d_sq["diag"]["dian"])
        self.assertEqual(d_lh["diag"]["erp"], d_sq["diag"]["erp"])
        self.assertAlmostEqual(
            sum(float(x.get("valor_dian") or 0) for x in d_lh["facturas"]),
            sum(float(x.get("valor_dian") or 0) for x in d_sq["facturas"]),
            places=2,
        )
        self.assertAlmostEqual(
            sum(float(x.get("ingreso") or 0) for x in d_lh["movimientos"]),
            sum(float(x.get("ingreso") or 0) for x in d_sq["movimientos"]),
            places=2,
        )

    def test_05_paridad_balance_prueba(self):
        b_sq = self.sq.balance_prueba()
        b_lh = lh_dim.balance_prueba()
        self.assertEqual(len(b_lh["filas"]), len(b_sq["filas"]))
        for k in ("anterior", "debito", "credito", "final"):
            self.assertAlmostEqual(
                float(b_lh["total"][k]),
                float(b_sq["total"][k]),
                places=2,
                msg=f"balance_prueba total.{k}: sq={b_sq['total'][k]} lh={b_lh['total'][k]}",
            )

    def test_06_paridad_conciliacion_fe(self):
        f_sq = self.sq.conciliacion_fe("890205645")
        f_lh = lh_dim.conciliacion_fe("890205645")
        self.assertEqual(len(f_lh["filas"]), len(f_sq["filas"]))
        for k, v_sq in (f_sq.get("total") or {}).items():
            if isinstance(v_sq, (int, float)):
                self.assertAlmostEqual(
                    float(f_lh["total"][k]),
                    float(v_sq),
                    places=2,
                    msg=f"conciliacion_fe total.{k}: sq={v_sq} lh={f_lh['total'][k]}",
                )

    def test_07_paridad_gestion_nf(self):
        g_sq = self.sq.gestion_nf("*")
        g_lh = lh_dim.gestion_nf("*")
        self.assertEqual(len(g_lh["filas"]), len(g_sq["filas"]))
        self.assertAlmostEqual(
            sum(float(x.get("ingreso") or 0) for x in g_lh["filas"]),
            sum(float(x.get("ingreso") or 0) for x in g_sq["filas"]),
            places=2,
        )
        # Verificar que las notas históricas migradas a di_gestion_base.parquet se conservan igual
        con_nota_sq = sum(1 for x in g_sq["filas"] if x.get("concepto") or x.get("observacion"))
        con_nota_lh = sum(1 for x in g_lh["filas"] if x.get("concepto") or x.get("observacion"))
        self.assertEqual(con_nota_lh, con_nota_sq)

    def test_08_paridad_ejecutar_motor_marval(self):
        # Probar unidades principales disponibles en el dian.db cargado (ej. 890205645 y 830012053 o 00101)
        disponibles = {x["compania"] for x in self.sq.conciliaciones("*")["conciliaciones"]}
        objetivos = [c for c in ("890205645", "830012053", "00101") if c in disponibles][:2]
        self.assertTrue(objetivos, f"Sin compañías esperadas en {sorted(disponibles)[:10]}")
        for comp in objetivos:
            e_sq = self.sq.ejecutar([comp], "paridad")["companias"][0]
            e_lh = lh_dim.ejecutar([comp], "paridad")["companias"][0]
            for k in ("Facturado", "No facturado", "Sin libros", "mov_no_facturado", "movimientos", "batch_ambiguo"):
                self.assertEqual(
                    int(e_lh.get(k) or 0),
                    int(e_sq.get(k) or 0),
                    f"ejecutar({comp}) {k}: sq={e_sq.get(k)} lh={e_lh.get(k)}",
                )
            self.assertEqual(e_lh.get("por_regla"), e_sq.get("por_regla"), f"ejecutar({comp}) por_regla")
        # Re-verificar totales tras re-ejecutar en ambos
        c_sq = self.sq.conciliaciones("*")["conciliaciones"]
        c_lh = lh_dim.conciliaciones("*")["conciliaciones"]
        by_sq = {x["compania"]: x for x in c_sq}
        by_lh = {x["compania"]: x for x in c_lh}
        for comp in objetivos:
            for k in ("valor_dian", "libros", "no_facturado", "diferencia", "dif_total", "valor_pend", "valor_sin"):
                self.assertAlmostEqual(
                    float(by_lh[comp][k]),
                    float(by_sq[comp][k]),
                    places=2,
                    msg=f"post-ejecutar({comp}) {k}: sq={by_sq[comp][k]} lh={by_lh[comp][k]}",
                )


if __name__ == "__main__":
    unittest.main()
