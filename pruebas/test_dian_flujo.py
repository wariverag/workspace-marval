"""Prueba funcional end-to-end del módulo DIAN + Blueprints Flask sobre Catalyst Lakehouse (modo local)."""
import io
import os
import shutil
import sys
import tempfile
import unittest

from openpyxl import Workbook, load_workbook

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from core import catalyst_client as cc
from core import lakehouse as lh_mod
from modulos.dian import catalogos as cat
from modulos.dian import gestion as gest
from modulos.dian import ingresos as dim
from modulos.dian.schema import LH


def _xlsx_bytes(headers, rows, sheet_name="Hoja1") -> bytes:
    wb = Workbook()
    ws = wb.active
    ws.title = sheet_name
    ws.append(headers)
    for r in rows:
        ws.append(r)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


class TestDianFlujoLakehouse(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="lh_flujo_test_")
        self._old_env = {k: os.environ.get(k) for k in ("MARVAL_LAKEHOUSE_MODE", "MARVAL_LOCAL_DATA_DIR", "MARVAL_LAKEHOUSE_TMP")}
        os.environ["MARVAL_LAKEHOUSE_MODE"] = "local"
        os.environ["MARVAL_LOCAL_DATA_DIR"] = self.tmp
        os.environ["MARVAL_LAKEHOUSE_TMP"] = os.path.join(self.tmp, "tmp_cache")
        cc.reset_local_store()
        lh_mod.close_thread_duckdb()
        LH.invalidate_local()
        cat.invalidar_catalogos()
        gest.invalidar_gestion()
        cat.reset_seeded()

    def tearDown(self):
        lh_mod.close_thread_duckdb()
        cc.reset_local_store()
        LH.invalidate_local()
        cat.invalidar_catalogos()
        gest.invalidar_gestion()
        cat.reset_seeded()
        for k, v in self._old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _cargar_escenario_base(self):
        dim.iniciar()
        dim.guardar_companias(
            [
                {"compania": "001", "nombre": "MARVAL TEST S.A.S.", "nit": "890205645", "factor": 1.0, "docs_factor": "", "nombre_matriz": ""},
            ],
            "qa",
        )
        dim.guardar_usuarios([{"usuario": "JPEREZ", "nombre": "Juan Pérez", "area": "CARTERA"}], "qa")
        dim.guardar_puc([{"codigo": "413001", "nombre": "Ventas de vivienda", "nivel": "Subcuenta"}], "qa")
        dim.guardar_conceptos([{"concepto": "PENDIENTE FACTURAR", "descripcion": "Pendiente emisión FE"}], "qa")
        dim.guardar_fiscal(
            [{"prefijo": "4130", "compania": "", "descripcion": "Ingresos ordinarios", "pct_ajuste": 0, "no_facturable": "", "depurar": 1}],
            "qa",
        )

        # 1. Informe DIAN (2 facturas: FE100 cruza automático, FE101 queda pendiente para cruce manual)
        dian_xlsx = _xlsx_bytes(
            ["Folio", "Prefijo", "NIT Emisor", "Total", "IVA", "Tipo de documento", "CUFE/CUDE", "Fecha Emisión", "NIT Receptor", "Nombre Receptor", "Estado", "Grupo"],
            [
                ["100", "FE", "890205645", 1190000, 190000, "Factura electrónica", "cufe100", "2026-01-15", "900111222", "CLIENTE UNO", "Aprobado", "Emitido"],
                ["101", "FE", "890205645", 500000, 0, "Factura electrónica", "cufe101", "2026-01-20", "900333444", "CLIENTE DOS", "Aprobado", "Emitido"],
            ],
        )
        # 2. Proveedor (FE100 coincide, FE102 solo en proveedor)
        prov_xlsx = _xlsx_bytes(
            ["PREFIJO", "CONSECUTIVO", "TOTAL_FACTURA", "TOTAL_BASE_IMPONIBLE", "TIPO_DOCUMENTO", "CUFE", "NUMERO_IDENTIFICACION", "NOMBRE_COMPLETO", "FECHA_FACTURACION", "ESTADO_DIAN", "DESCRIPCION_DIAN", "ESTADO_FACTURA", "CANTIDAD_DE_VECES_RECHAZADA"],
            [
                ["FE", "100", 1190000, 1000000, "FV", "cufe100", "900111222", "CLIENTE UNO", "2026-01-15", "OK", "Aceptada", "Exitosa", 0],
                ["FE", "102", 250000, 250000, "FV", "cufe102", "900555666", "CLIENTE TRES", "2026-01-22", "ERR", "Rechazada", "Fallida", 2],
            ],
        )
        # 3. ERP (enlaza BATCH 5001 -> FE100)
        erp_xlsx = _xlsx_bytes(
            ["Cod. Cia", "Prefijo", "Consecutivo", "Batch", "AN8", "Nombre Cliente", "HC", "Proyecto", "Fec. Fact", "IVA", "Vr Total", "Tipo Doc", "Estado FE", "Usuario"],
            [
                ["001", "FE", "100", "5001", "10001", "CLIENTE UNO", "10", "P1", "2026-01-15", 190000, 1190000, "FV", "OK", "JPEREZ"],
            ],
        )
        # 4. Auxiliar (3 movimientos: uno por BATCH 5001 para FE100, uno sin batch por 500.000 para cruce manual con FE101, uno no facturado por 300.000)
        aux_xlsx = _xlsx_bytes(
            ["COMPANIA", "SUCURSAL", "CIUDAD", "CODIGO_CUENTA", "AN8", "DESCRIPCION_AN8", "FECHA", "LIBRO", "DESCRIPCION_CUENTA", "DOCUMENTO", "TIPO_DOCUMENTO", "PROYECTO", "DESCRIPCION_PROYECTO", "BATCH", "DESCRIPCION_BATCH", "CUENTA_CONTABLE", "INICIAL", "DEBITO", "CREDITO", "USUARIO_CREACION", "USUARIO_TRANSACCION"],
            [
                ["001", "01", "BGA", "413001", "10001", "900111222 CLIENTE UNO", "2026-01-15", "AA", "Ventas vivienda", "100", "FV", "P1", "Torre 1", "5001", "Venta apto", "413001", 0, 0, 1000000, "JPEREZ", "JPEREZ"],
                ["001", "01", "BGA", "413001", "10002", "900999888 OTRO TERCERO", "2026-01-25", "AA", "Ventas vivienda", "200", "RI", "P1", "Torre 1", "5002", "Ajuste manual", "413001", 0, 0, 500000, "JPEREZ", "JPEREZ"],
                ["001", "01", "BGA", "413001", "10003", "900777888 CLIENTE NF", "2026-01-28", "AA", "Ventas vivienda", "300", "RI", "P1", "Torre 1", "5003", "Pendiente", "413001", 0, 0, 300000, "JPEREZ", "JPEREZ"],
            ],
        )

        # Descartar una carga previa para verificar el flujo de descartar
        c_tmp = dim.importar("prov", [("prov_tmp.xlsx", prov_xlsx)], "qa")["carga"]
        self.assertEqual(c_tmp["estado"], "Por publicar")
        prev = dim.filas_carga(c_tmp["id"])
        self.assertEqual(prev["total"], 2)
        dim.descartar(c_tmp["id"])
        self.assertEqual(dim.detalle_carga(c_tmp["id"])["estado"], "Descartada")

        # Importar y publicar las 4 fuentes
        cids = {}
        for tipo, nom, raw in [
            ("dian", "dian.xlsx", dian_xlsx),
            ("prov", "prov.xlsx", prov_xlsx),
            ("erp", "erp.xlsx", erp_xlsx),
            ("aux", "aux.xlsx", aux_xlsx),
        ]:
            imp = dim.importar(tipo, [(nom, raw)], "qa")["carga"]
            cids[tipo] = imp["id"]
            pub = dim.publicar(imp["id"], "qa")
            self.assertTrue(pub["ok"])
        return cids

    def test_flujo_completo_lakehouse(self):
        cids = self._cargar_escenario_base()

        # Verificar conteos en cargas() y validación proveedor
        self.assertEqual(dim.cargas("dian")["en_base"], 2)
        self.assertEqual(dim.cargas("aux")["en_base"], 3)
        prov_info = dim.cargas("prov")
        self.assertTrue(prov_info["validacion"]["hay_proveedor"])
        self.assertEqual(prov_info["validacion"]["conteo"]["Igual"], 1)

        # Ejecutar conciliación
        ej = dim.ejecutar(["890205645"], "qa")
        self.assertTrue(ej["ok"])
        c0 = ej["companias"][0]
        self.assertEqual(c0["Facturado"], 1)
        self.assertEqual(c0["movimientos"], 3)

        # Tablero, conciliaciones, detalle compañía, reportes, balance, conciliacion FE y GNF
        tab = dim.tablero("2026-01")
        self.assertAlmostEqual(tab["kpi"]["ingresos"], 1800000.0, places=2)
        self.assertAlmostEqual(tab["kpi"]["dian"], 1500000.0, places=2)
        self.assertAlmostEqual(tab["kpi"]["facturado"], 1000000.0, places=2)
        self.assertAlmostEqual(tab["kpi"]["no_facturado"], 800000.0, places=2)

        concs = dim.conciliaciones("2026-01")
        self.assertEqual(len(concs["conciliaciones"]), 1)

        det = dim.detalle_compania("890205645", "2026-01")
        self.assertEqual(len(det["facturas"]), 2)
        self.assertEqual(len(det["movimientos"]), 3)
        self.assertEqual(det["diag"]["erp"], 1)

        # Cruce manual de FE101 con el movimiento de 500.000
        mov_500 = [m for m in det["movimientos"] if abs(m["ingreso"] - 500000) < 1][0]
        dim.cruce_manual("890205645", "FE101", [mov_500["id"]], "qa", "Cruce de prueba")
        det2 = dim.detalle_compania("890205645", "2026-01")
        self.assertEqual(sum(1 for f in det2["facturas"] if f["estado"] == "Facturado"), 2)

        # Quitar propuestas automáticas (mantiene manuales)
        qp = dim.quitar_propuestas("890205645", "qa")
        self.assertEqual(qp["quedan_manuales"], 1)
        self.assertEqual(qp["quedan_auto"], 0)

        # Deshacer manual y volver a conciliar automático
        dim.deshacer_manual("890205645", "FE101", "qa")
        dim.ejecutar(["890205645"], "qa")

        # Gestión + compactación híbrida (Data Store delta → Stratus Parquet)
        mov_300 = [m for m in det["movimientos"] if abs(m["ingreso"] - 300000) < 1][0]
        dim.gestion("890205645", "mov", [mov_300["id"]], "En trámite con gerencia", "qa", "", "PENDIENTE FACTURAR")
        gnf1 = dim.gestion_nf("*")
        self.assertEqual(len(gnf1["filas"]), 2)
        nota_antes = [x for x in gnf1["filas"] if x["id"] == mov_300["id"]][0]
        self.assertEqual(nota_antes["concepto"], "PENDIENTE FACTURAR")

        comp_res = dim.compactar_gestion()
        self.assertGreaterEqual(comp_res["compactadas"], 1)
        # Tras compactar, la tabla di_gestion en Data Store queda vacía pero la nota sigue visible desde Parquet
        self.assertEqual(len(cc.zcql_fetch_all("di_gestion", "ROWID")), 0)
        gnf2 = dim.gestion_nf("*")
        nota_desp = [x for x in gnf2["filas"] if x["id"] == mov_300["id"]][0]
        self.assertEqual(nota_desp["concepto"], "PENDIENTE FACTURAR")

        # Asignar usuario manual
        dim.asignar_usuario([mov_300["id"]], "JPEREZ", "qa")

        # Balance de prueba y Conciliación FE + ajuste
        bal = dim.balance_prueba(fecha_desde="2026-01-01", fecha_hasta="2026-01-31")
        self.assertAlmostEqual(bal["total"]["credito"], 1800000.0, places=2)
        self.assertAlmostEqual(bal["total"]["final"], -1800000.0, places=2)
        dim.guardar_ajuste_fe("890205645", "2026-01-01|2026-01-31", "001", "413001", 10000, -5000, "Ajuste QA", "qa")
        cfe = dim.conciliacion_fe("890205645", "2026-01-01", "2026-01-31")
        self.assertGreaterEqual(len(cfe["filas"]), 1)

        # Exportes Excel válidos
        for fn in (
            lambda: dim.excel_carga(cids["aux"]),
            lambda: dim.excel("facturas", "2026-01"),
            lambda: dim.excel("sin", "2026-01"),
            lambda: dim.excel("prov", "2026-01"),
            lambda: dim.excel("resumen", "2026-01"),
            lambda: dim.gnf_excel("*"),
            lambda: dim.balance_excel(fecha_desde="2026-01-01", fecha_hasta="2026-01-31"),
            lambda: dim.conciliacion_fe_excel(unidad="890205645", fecha_desde="2026-01-01", fecha_hasta="2026-01-31"),
        ):
            nom, raw = fn()
            self.assertTrue(nom.endswith(".xlsx"))
            wb = load_workbook(io.BytesIO(raw), read_only=True)
            self.assertGreaterEqual(len(wb.sheetnames), 1)
            wb.close()

        # Eliminar carga publicada
        elim = dim.eliminar_carga(cids["prov"], "qa")
        self.assertEqual(elim["filas"], 2)
        self.assertEqual(dim.cargas("prov")["en_base"], 0)

    def test_flask_routes_end_to_end(self):
        self._cargar_escenario_base()
        dim.ejecutar(["890205645"], "qa")

        from app import app
        client = app.test_client()

        # Iniciar sesión local vía session transaction (admin)
        with client.session_transaction() as sess:
            sess["usuario"] = "admin"
            sess["nombre"] = "Administrador MARVAL"
            sess["rol"] = "admin"
            sess["permisos"] = {}
            sess["activo"] = True

        r_idx = client.get("/", headers={"Accept-Encoding": "gzip"})
        self.assertEqual(r_idx.status_code, 200)
        self.assertIn("ETag", r_idx.headers)

        r_tab = client.get("/api/dian?mes=2026-01")
        self.assertEqual(r_tab.status_code, 200)
        self.assertAlmostEqual(r_tab.get_json()["kpi"]["ingresos"], 1800000.0, places=2)

        r_conc = client.get("/api/dian/conciliaciones?mes=2026-01")
        self.assertEqual(r_conc.status_code, 200)
        self.assertEqual(len(r_conc.get_json()["conciliaciones"]), 1)

        r_est = client.get("/api/dian/dm/resumen?conteos=1")
        self.assertEqual(r_est.status_code, 200)
        est = r_est.get_json()
        self.assertTrue(est["ok"])
        self.assertEqual(est["backend_motor"], "lakehouse")
        self.assertGreaterEqual(est["total_tablas"], 20)

        r_tbl = client.get("/api/dian/dm/tabla/di_aux?pagina=1&por_pagina=10")
        self.assertEqual(r_tbl.status_code, 200)
        tbl_j = r_tbl.get_json()
        self.assertEqual(tbl_j["total"], 3)
        self.assertEqual(tbl_j["capa"], "stratus_parquet")

        r_csv = client.get("/api/dian/dm/tabla/di_aux/exportar?formato=csv")
        self.assertEqual(r_csv.status_code, 200)
        self.assertIn(b"cuenta_contable", r_csv.data)

        r_mnt = client.get("/api/dian/dm/mantenimiento")
        self.assertEqual(r_mnt.status_code, 200)
        mnt = r_mnt.get_json()
        self.assertTrue(mnt["ok"])
        self.assertTrue(mnt["esquema"]["ok"])

        r_st = client.post("/api/dian/dm/mantenimiento/stratus-test")
        self.assertEqual(r_st.status_code, 200)
        self.assertTrue(r_st.get_json()["ok"])

        # Probar flujo completo de migración UI desde Stratus con un SQLite mínimo en migracion/test.db
        import sqlite3
        import time as _time
        tmp_db = os.path.join(self.tmp, "mini_mig.db")
        con = sqlite3.connect(tmp_db)
        con.executescript("""
            CREATE TABLE di_reglas(clave TEXT, valor TEXT);
            CREATE TABLE di_companias(compania TEXT, nombre TEXT, nit TEXT, factor REAL, docs_factor TEXT, nombre_matriz TEXT, actualizado_por TEXT, actualizado_en TEXT);
            CREATE TABLE di_dian(id INTEGER, carga_id INTEGER, compania TEXT, factura TEXT, tipo_doc TEXT, cufe TEXT, prefijo TEXT, folio TEXT, fecha TEXT, nit TEXT, receptor TEXT, iva REAL, total REAL, valor REAL, estado TEXT, grupo TEXT);
            CREATE TABLE di_aux(id INTEGER, carga_id INTEGER, compania TEXT, sucursal TEXT, ciudad TEXT, codigo_cuenta TEXT, an8 TEXT, descripcion_an8 TEXT, fecha TEXT, libro TEXT, descripcion_cuenta TEXT, documento TEXT, tipo_documento TEXT, proyecto TEXT, descripcion_proyecto TEXT, batch TEXT, descripcion_batch TEXT, cuenta_contable TEXT, inicial REAL, debito REAL, credito REAL, usuario TEXT, mes TEXT);
            INSERT INTO di_companias VALUES('001', 'MARVAL', '890205645', 1.0, '', 'MARVAL', 'qa', '2026-01-01');
            INSERT INTO di_dian VALUES(1, 1, '890205645', 'FE1', 'FV', 'c1', 'FE', '1', '2026-01-10', '9001', 'CLI', 0, 1000, 1000, 'OK', 'Emitido');
            INSERT INTO di_aux VALUES(1, 1, '001', '01', 'BGA', '4130', '1', '9001 CLI', '2026-01-10', 'AA', 'Ventas', '1', 'FV', 'P1', 'P', 'B1', 'V', '4130', 0, 0, 1000, 'JP', '2026-01');
        """)
        con.close()
        with open(tmp_db, "rb") as f:
            cc.stratus_put("migracion/mini_mig.db", f.read())

        r_ls = client.get("/api/dian/dm/migrar/stratus?prefix=migracion/")
        self.assertEqual(r_ls.status_code, 200)
        self.assertTrue(any(a["key"] == "migracion/mini_mig.db" for a in r_ls.get_json()["archivos"]))

        r_sub = client.post("/api/dian/dm/migrar/subir", json={"origen": "stratus", "stratus_key": "migracion/mini_mig.db"})
        self.assertEqual(r_sub.status_code, 200)
        tok = r_sub.get_json()["mig_token"]

        r_dry = client.post("/api/dian/dm/migrar/analizar", json={"mig_token": tok, "companias": ["890205645"]})
        self.assertEqual(r_dry.status_code, 200)
        self.assertEqual(r_dry.get_json()["por_compania"][0]["dian"], 1)

        r_go = client.post("/api/dian/dm/migrar/ejecutar", json={"mig_token": tok, "companias": ["890205645"], "modo_resultados": "omitir"})
        self.assertEqual(r_go.status_code, 202)
        jid = r_go.get_json()["job_id"]
        for _ in range(60):
            rj = client.get(f"/api/dian/job/{jid}").get_json()
            if rj["estado"] in ("Completado", "Error"):
                break
            _time.sleep(0.05)
        self.assertEqual(rj["estado"], "Completado", rj)
        self.assertTrue(rj["resultado"]["cuadre"]["ok"])

        r_cu = client.post("/api/dian/dm/migrar/cuadrar", json={"mig_token": tok, "companias": ["890205645"]})
        self.assertEqual(r_cu.status_code, 200)
        self.assertTrue(r_cu.get_json()["ok"])

        r_del = client.post("/api/dian/dm/migrar/stratus/eliminar", json={"stratus_key": "migracion/mini_mig.db"})
        self.assertEqual(r_del.status_code, 200)

        r_esq = client.get("/api/dian/dev/check_schema")
        self.assertEqual(r_esq.status_code, 200)
        self.assertTrue(r_esq.get_json()["ok"])

    def test_remigracion_limpia_particiones_obsoletas(self):
        """Re-migrar un dian.db más actualizado donde cambian particiones (ej. sub-códigos consolidados en matriz) no deja duplicados."""
        import sqlite3
        from modulos.dian import migrador as mig

        db_v1 = os.path.join(self.tmp, "v1.db")
        con = sqlite3.connect(db_v1)
        con.executescript("""
            CREATE TABLE di_aux(id INTEGER, carga_id INTEGER, compania TEXT, sucursal TEXT, ciudad TEXT, codigo_cuenta TEXT, an8 TEXT, descripcion_an8 TEXT, fecha TEXT, libro TEXT, descripcion_cuenta TEXT, documento TEXT, tipo_documento TEXT, proyecto TEXT, descripcion_proyecto TEXT, batch TEXT, descripcion_batch TEXT, cuenta_contable TEXT, inicial REAL, debito REAL, credito REAL, usuario TEXT, mes TEXT);
            CREATE TABLE di_res_mov(aux_id INTEGER, compania TEXT, factura TEXT, estado TEXT, diferencia REAL, etapa TEXT, observacion TEXT, area TEXT);
            INSERT INTO di_aux VALUES(1, 1, '00101', '', '', '', '', '', '2026-01-10', 'AA', '', '', '', '', '', '', '', '4130', 0, 0, 1000, 'U', '2026-01');
            INSERT INTO di_aux VALUES(2, 1, '00201', '', '', '', '', '', '2026-02-10', 'AA', '', '', '', '', '', '', '', '4130', 0, 0, 2000, 'U', '2026-02');
            INSERT INTO di_res_mov VALUES(1, '00101', '', 'No facturado', 0, '', '', 'CARTERA');
            INSERT INTO di_res_mov VALUES(2, '00201', '', 'No facturado', 0, '', '', 'CARTERA');
        """)
        con.close()

        r1 = mig.migrar_desde_sqlite(db_v1)
        self.assertTrue(r1["ok"])
        self.assertEqual(LH.query_tuples("SELECT COUNT(*) FROM di_res_mov", tablas=["di_res_mov"])[0][0], 2)
        self.assertEqual(LH.query_tuples("SELECT COUNT(*) FROM di_aux", tablas=["di_aux"])[0][0], 2)

        # v2 consolida ambos movimientos bajo la matriz 890205645 y elimina 2026-02
        db_v2 = os.path.join(self.tmp, "v2.db")
        con = sqlite3.connect(db_v2)
        con.executescript("""
            CREATE TABLE di_aux(id INTEGER, carga_id INTEGER, compania TEXT, sucursal TEXT, ciudad TEXT, codigo_cuenta TEXT, an8 TEXT, descripcion_an8 TEXT, fecha TEXT, libro TEXT, descripcion_cuenta TEXT, documento TEXT, tipo_documento TEXT, proyecto TEXT, descripcion_proyecto TEXT, batch TEXT, descripcion_batch TEXT, cuenta_contable TEXT, inicial REAL, debito REAL, credito REAL, usuario TEXT, mes TEXT);
            CREATE TABLE di_res_mov(aux_id INTEGER, compania TEXT, factura TEXT, estado TEXT, diferencia REAL, etapa TEXT, observacion TEXT, area TEXT);
            INSERT INTO di_aux VALUES(1, 1, '00101', '', '', '', '', '', '2026-01-10', 'AA', '', '', '', '', '', '', '', '4130', 0, 0, 1000, 'U', '2026-01');
            INSERT INTO di_res_mov VALUES(1, '890205645', '', 'No facturado', 0, '', '', 'CARTERA');
        """)
        con.close()

        r2 = mig.migrar_desde_sqlite(db_v2)
        self.assertTrue(r2["ok"])
        from modulos.dian.schema import res_mov_bucket
        # Buckets de di_res_mov que ya no existen en v2 + 2026-02 (en di_aux) deben haber sido eliminados del manifiesto
        expected_obs = len({res_mov_bucket("00101"), res_mov_bucket("00201")} - {res_mov_bucket("890205645")}) + 1
        self.assertEqual(r2["particiones_obsoletas_limpiadas"], expected_obs)
        self.assertEqual(LH.query_tuples("SELECT COUNT(*) FROM di_res_mov", tablas=["di_res_mov"])[0][0], 1)
        self.assertEqual(LH.query_tuples("SELECT DISTINCT compania FROM di_res_mov", tablas=["di_res_mov"]), [("890205645",)])
        self.assertEqual(LH.query_tuples("SELECT COUNT(*) FROM di_aux", tablas=["di_aux"])[0][0], 1)


if __name__ == "__main__":
    unittest.main()
