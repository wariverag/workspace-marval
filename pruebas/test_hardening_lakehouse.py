"""Pruebas de endurecimiento por fases de WorkSpace_DIAN_Lakehouse.

Fase 1:
- Compatibilidad estricta con firmas de zcatalyst_sdk 1.5.0 en Stratus (put_object, get_object, list_paged_objects, delete_objects).
- Seguridad del GC de Stratus (min_age_sec y extracción de epoch en el nombre cuando falta last_modified).
- Contratos HTTP exactos de templates/index.html (archivos multipart, por_compania en GNF, cuentas en /api/dian/cuenta).
- Matriz de permisos RBAC con usuarios NO-admin contra el árbol real de config/auth.py.
- Higiene UTF-8 (sin BOM ni mojibake) en config/auth.py.
"""
import io
import os
import shutil
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from openpyxl import Workbook

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from config import auth
from core import catalyst_client as cc
from core import lakehouse as lh_mod
from core import locks_jobs as lj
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


class _FakeStratusObject:
    """Imita StratusObject de zcatalyst_sdk 1.5.0: NO expone .key ni .size directos; usa object_details / to_dict()."""

    def __init__(self, details: dict):
        self.object_details = dict(details)

    def to_dict(self):
        return dict(self.object_details)


class _StrictSdk150Bucket:
    """Mock fiel a las firmas exactas de zcatalyst_sdk 1.5.0 (stratus/bucket.py)."""

    def __init__(self):
        self.objects = {}  # key -> {"body": bytes, "options": dict, "last_modified": Optional[str]}
        self.put_calls = []
        self.list_calls = []
        self.delete_many_calls = []
        self.delete_single_calls = []

    def put_object(self, key: str, body: bytes, options=None):
        assert isinstance(key, str) and key, "key inválido"
        assert isinstance(body, (bytes, bytearray)), f"SDK 1.5.0 espera bytes, recibió {type(body)}"
        assert options is None or isinstance(options, dict), "options debe ser dict"
        self.put_calls.append((key, len(body), dict(options or {})))
        self.objects[key] = {
            "body": bytes(body),
            "options": dict(options or {}),
            "last_modified": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        return True

    def get_object(self, key: str, options=None):
        return self.objects[key]["body"]

    def delete_object(self, key: str, version_id=None, ttl=None):
        self.delete_single_calls.append(key)
        self.objects.pop(key, None)
        return {"message": "Object Deletion successful"}

    def delete_objects(self, objects, ttl=None):
        assert isinstance(objects, list) and all(isinstance(o, dict) and "key" in o for o in objects)
        keys = [o["key"] for o in objects]
        self.delete_many_calls.append(keys)
        for k in keys:
            self.objects.pop(k, None)
        return {"message": "Object deletion scheduled"}

    def list_paged_objects(self, max_keys=None, prefix=None, next_token=None, folder_listing=False, order_by=None):
        # Nota: pasar continuation_token=... lanzará TypeError exactamente como el SDK real.
        self.list_calls.append({"max_keys": max_keys, "prefix": prefix, "next_token": next_token})
        matching = sorted(k for k in self.objects if not prefix or k.startswith(prefix))
        # Paginación artificial de a 2 elementos para ejercitar next_token y truncated="true"/"false" (strings)
        start = int(next_token) if next_token is not None else 0
        page = matching[start : start + 2]
        more = (start + 2) < len(matching)
        contents = [
            _FakeStratusObject({
                "key": k,
                "size": len(self.objects[k]["body"]),
                "last_modified": self.objects[k].get("last_modified"),
            })
            for k in page
        ]
        return {
            "key_count": len(contents),
            "max_keys": max_keys,
            "truncated": "true" if more else "false",
            "next_continuation_token": str(start + 2) if more else None,
            "contents": contents,
        }


class TestFase1StratusSdk150YGC(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="lh_f1_sdk_")
        self._old_env = {k: os.environ.get(k) for k in ("MARVAL_LAKEHOUSE_MODE", "MARVAL_LOCAL_DATA_DIR", "MARVAL_LAKEHOUSE_TMP")}
        os.environ["MARVAL_LAKEHOUSE_MODE"] = "local"
        os.environ["MARVAL_LOCAL_DATA_DIR"] = self.tmp
        os.environ["MARVAL_LAKEHOUSE_TMP"] = os.path.join(self.tmp, "tmp_cache")
        cc.reset_local_store()
        lh_mod.close_thread_duckdb()

    def tearDown(self):
        lh_mod.close_thread_duckdb()
        cc.reset_local_store()
        for k, v in self._old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_sdk_150_put_get_list_paginado_y_delete_many(self):
        fake_bkt = _StrictSdk150Bucket()
        with patch.object(cc, "is_catalyst_mode", return_value=True), patch.object(cc, "_bucket", return_value=fake_bkt):
            cc.stratus_put("lakehouse/t/a.parquet", b"AAA", content_type="application/octet-stream")
            cc.stratus_put("lakehouse/t/b.parquet", b"BBBB", content_type="application/octet-stream")
            cc.stratus_put("lakehouse/t/c.parquet", b"CCCCC", content_type="application/octet-stream")

            # Verifica firma put_object con options={"overwrite": "true", "content_type": ...}
            self.assertEqual(len(fake_bkt.put_calls), 3)
            self.assertEqual(fake_bkt.put_calls[0][2], {"overwrite": "true", "content_type": "application/octet-stream"})

            # Verifica get_object
            self.assertEqual(cc.stratus_get("lakehouse/t/b.parquet"), b"BBBB")

            # Verifica list_paged_objects con next_token, StratusObject.to_dict() y truncated="false"
            listed = cc.stratus_list("lakehouse/t/")
            self.assertEqual([o["key"] for o in listed], ["lakehouse/t/a.parquet", "lakehouse/t/b.parquet", "lakehouse/t/c.parquet"])
            self.assertEqual(len(fake_bkt.list_calls), 2)  # 2 páginas exactas, no bucle infinito por "false"
            self.assertEqual(fake_bkt.list_calls[1]["next_token"], "2")
            self.assertTrue(all(o["last_modified_ts"] is not None for o in listed))

            # Verifica delete_many en lote vía delete_objects
            deleted = cc.stratus_delete_many(["lakehouse/t/a.parquet", "lakehouse/t/c.parquet"])
            self.assertEqual(deleted, 2)
            self.assertEqual(fake_bkt.delete_many_calls, [["lakehouse/t/a.parquet", "lakehouse/t/c.parquet"]])
            self.assertEqual([o["key"] for o in cc.stratus_list("lakehouse/t/")], ["lakehouse/t/b.parquet"])

    def test_gc_stratus_respeta_min_age_sin_last_modified_y_usa_epoch_en_key(self):
        lh = lh_mod.LakehouseManager("gcmod", {"t1": [("id", "BIGINT")]})
        r1 = lh.write_partition("t1", "P1", [{"id": 1}])
        # El nombre debe incluir epoch embebido v1_<epoch>_<hex>.parquet
        self.assertIsNotNone(lh._extract_key_epoch(r1["object_key"]))

        now = int(time.time())
        active_key = r1["object_key"]
        fake_objs = [
            {"key": active_key, "size": 100, "last_modified_ts": now - 5000},  # activo: nunca borrar
            {"key": "lakehouse/gcmod/t1/part=P1/v0_sin_ts.parquet", "size": 100, "last_modified_ts": None},  # sin ts ni epoch: NO borrar
            {"key": f"lakehouse/gcmod/t1/part=P1/v1_{now - 60}_aaaaaa.parquet", "size": 100, "last_modified_ts": None},  # reciente (<900s): NO borrar
            {"key": f"lakehouse/gcmod/t1/part=P1/v1_{now - 1800}_bbbbbb.parquet", "size": 100, "last_modified_ts": None},  # viejo por epoch (>900s): SÍ borrar
            {"key": "lakehouse/gcmod/t1/part=P1/v0_old_lm.parquet", "size": 100, "last_modified_ts": now - 3600},  # viejo por last_modified: SÍ borrar
        ]
        deleted_batches = []
        with patch.object(cc, "stratus_list", return_value=fake_objs), \
             patch.object(cc, "stratus_delete_many", side_effect=lambda ks, **kw: deleted_batches.append(list(ks)) or len(ks)):
            n = lh.gc_stratus_obsoletos(min_age_sec=900)

        self.assertEqual(n, 2)
        self.assertEqual(
            sorted(deleted_batches[0]),
            sorted([
                f"lakehouse/gcmod/t1/part=P1/v1_{now - 1800}_bbbbbb.parquet",
                "lakehouse/gcmod/t1/part=P1/v0_old_lm.parquet",
            ]),
        )


class TestFase1ContratosUiYPermisosNoAdmin(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="lh_f1_ui_")
        self._old_env = {k: os.environ.get(k) for k in ("MARVAL_LAKEHOUSE_MODE", "MARVAL_LOCAL_DATA_DIR", "MARVAL_LAKEHOUSE_TMP")}
        self._old_archivo = auth.ARCHIVO
        os.environ["MARVAL_LAKEHOUSE_MODE"] = "local"
        os.environ["MARVAL_LOCAL_DATA_DIR"] = self.tmp
        os.environ["MARVAL_LAKEHOUSE_TMP"] = os.path.join(self.tmp, "tmp_cache")
        auth.ARCHIVO = os.path.join(self.tmp, "usuarios.json")
        cc.reset_local_store()
        lh_mod.close_thread_duckdb()
        LH.invalidate_local()
        cat.invalidar_catalogos()
        gest.invalidar_gestion()
        cat.reset_seeded()

        # Sembrar usuarios locales con permisos acotados (NO-admin)
        auth.guardar_usuario("admin", "Admin", "admin", {}, True, "clave123")
        auth.guardar_usuario(
            "u_carga",
            "Usuario Carga DIAN",
            "usuario",
            {"di-dash": ["ver"], "di-fdian": ["ver", "cargar"]},
            True,
            "clave123",
        )
        auth.guardar_usuario(
            "u_conc",
            "Usuario Conciliador",
            "usuario",
            {"di-conc": ["ver", "procesar", "editar"]},
            True,
            "clave123",
        )
        auth.guardar_usuario(
            "u_rep_gnf",
            "Usuario Reportes y GNF",
            "usuario",
            {"di-dash": ["ver", "editar"], "di-rfac": ["ver", "descargar"], "di-rsin": [], "di-gnf": ["ver", "editar"]},
            True,
            "clave123",
        )
        auth.guardar_usuario(
            "u_param",
            "Usuario Parametros",
            "usuario",
            {"di-dash": ["ver"], "di-cia": ["ver", "editar"]},
            True,
            "clave123",
        )

        # Escenario base mínimo
        dim.iniciar()
        dim.guardar_companias([{"compania": "001", "nombre": "MARVAL TEST", "nit": "890205645", "factor": 1.0, "docs_factor": "", "nombre_matriz": ""}], "qa")
        dim.guardar_usuarios([{"usuario": "JPEREZ", "nombre": "Juan Pérez", "area": "CARTERA"}], "qa")
        dim.guardar_conceptos([{"concepto": "PENDIENTE FACTURAR", "descripcion": "Pendiente"}], "qa")

        self.dian_xlsx = _xlsx_bytes(
            ["Folio", "Prefijo", "NIT Emisor", "Total", "IVA", "Tipo de documento", "CUFE/CUDE", "Fecha Emisión", "NIT Receptor", "Nombre Receptor", "Estado", "Grupo"],
            [["100", "FE", "890205645", 1190000, 190000, "Factura electrónica", "c100", "2026-01-15", "900111222", "CLI 1", "Aprobado", "Emitido"]],
        )
        self.aux_xlsx = _xlsx_bytes(
            ["COMPANIA", "SUCURSAL", "CIUDAD", "CODIGO_CUENTA", "AN8", "DESCRIPCION_AN8", "FECHA", "LIBRO", "DESCRIPCION_CUENTA", "DOCUMENTO", "TIPO_DOCUMENTO", "PROYECTO", "DESCRIPCION_PROYECTO", "BATCH", "DESCRIPCION_BATCH", "CUENTA_CONTABLE", "INICIAL", "DEBITO", "CREDITO", "USUARIO_CREACION", "USUARIO_TRANSACCION"],
            [["001", "01", "BGA", "413001", "10001", "900111222 CLI 1", "2026-01-15", "AA", "Ventas", "100", "RI", "P1", "T1", "5001", "Pend", "413001", 0, 0, 300000, "JPEREZ", "JPEREZ"]],
        )
        c_aux = dim.importar("aux", [("aux.xlsx", self.aux_xlsx)], "qa")["carga"]
        dim.publicar(c_aux["id"], "qa")
        dim.ejecutar(["890205645"], "qa")
        self.mov_id = dim.gestion_nf("*")["filas"][0]["id"]

    def tearDown(self):
        auth.ARCHIVO = self._old_archivo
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

    def _client_as(self, usuario: str):
        from app import app
        c = app.test_client()
        with c.session_transaction() as sess:
            sess["usuario"] = usuario
            sess["dia"] = time.strftime("%Y-%m-%d")
        return c

    def test_auth_py_utf8_limpio_sin_bom_ni_mojibake(self):
        raw = open(os.path.join(ROOT, "config", "auth.py"), "rb").read()
        self.assertFalse(raw.startswith(b"\xef\xbb\xbf"), "config/auth.py no debe tener BOM UTF-8")
        txt = raw.decode("utf-8")
        self.assertNotIn("Ã", txt)
        self.assertNotIn("â€", txt)
        self.assertIn("Operación Contable", txt)

    def test_usuario_carga_contrato_archivos_plural_y_permisos_reales(self):
        c = self._client_as("u_carga")
        # Ver cargas DIAN → 200
        self.assertEqual(c.get("/api/dian/cargas/dian").status_code, 200)
        # Importar DIAN usando campo plural 'archivos' (contrato exacto de index.html) → 200
        r_imp = c.post(
            "/api/dian/importar/dian",
            data={"archivos": (io.BytesIO(self.dian_xlsx), "dian_ui.xlsx")},
            content_type="multipart/form-data",
        )
        self.assertEqual(r_imp.status_code, 200, r_imp.get_data(as_text=True))
        cid = r_imp.get_json()["carga"]["id"]

        # Descargar Excel de la carga (requiere di-fdian/ver) → 200
        r_xls = c.get(f"/api/dian/carga/{cid}/excel")
        self.assertEqual(r_xls.status_code, 200)

        # Publicar sin permiso 'publicar' → 403
        self.assertEqual(c.post(f"/api/dian/carga/{cid}/publicar").status_code, 403)

        # Descartar su propio borrador (requiere di-fdian/cargar) → 200
        self.assertEqual(c.post(f"/api/dian/carga/{cid}/descartar").status_code, 200)

        # Importar AUX sin permiso di-faux → 403
        r_aux = c.post(
            "/api/dian/importar/aux",
            data={"archivos": (io.BytesIO(self.aux_xlsx), "aux_ui.xlsx")},
            content_type="multipart/form-data",
        )
        self.assertEqual(r_aux.status_code, 403)

        # Lectura de parámetros con di-dash/ver → 200; escritura sin di-cia/editar → 403
        self.assertEqual(c.get("/api/dian/param/reglas").status_code, 200)
        self.assertEqual(c.put("/api/dian/param/companias", json={"filas": []}).status_code, 403)

    def test_usuario_reportes_y_gnf_contrato_por_compania(self):
        c = self._client_as("u_rep_gnf")
        # Reporte de facturas (di-rfac) → 200; reporte sin factura (di-rsin denegado explícito) → 403;
        # descargar resumen sin permiso 'descargar' en di-dash ni di-rres → 403
        self.assertEqual(c.get("/api/dian/reporte/facturas").status_code, 200)
        self.assertEqual(c.get("/api/dian/reporte/facturas/excel").status_code, 200)
        self.assertEqual(c.get("/api/dian/reporte/sin").status_code, 403)
        self.assertEqual(c.get("/api/dian/reporte/resumen/excel").status_code, 403)

        # Gestión desde dashboard (di-dash/editar) → 200
        r_g = c.post(
            "/api/dian/gestion",
            json={"compania": "890205645", "tipo": "mov", "claves": [self.mov_id], "texto": "Seguimiento", "concepto": "PENDIENTE FACTURAR"},
        )
        self.assertEqual(r_g.status_code, 200, r_g.get_data(as_text=True))

        # GNF masivo con payload exacto de index.html: {"por_compania": {comp: [ids]}, ...} → 200
        r_gnf = c.post(
            "/api/dian/gnf/gestion",
            json={"por_compania": {"890205645": [self.mov_id]}, "concepto": "PENDIENTE FACTURAR", "texto": "Clasificado UI"},
        )
        self.assertEqual(r_gnf.status_code, 200, r_gnf.get_data(as_text=True))
        self.assertEqual(r_gnf.get_json()["n"], 1)

        # Endpoint /api/dian/cuenta con parámetro 'cuentas' separado por comas → 200
        r_cta = c.get("/api/dian/cuenta?mes=2026-01&cuentas=413001")
        self.assertEqual(r_cta.status_code, 200)
        self.assertEqual(r_cta.get_json()["n"], 1)

        # Importar GNF con di-gnf/editar → pasa autorización (400 por falta de archivo, no 403)
        self.assertEqual(c.post("/api/dian/gnf/importar").status_code, 400)

    def test_usuario_conciliador_job_status_y_usuario_parametros(self):
        jid = lj.create_job("ejecutar", "u_conc")
        c_conc = self._client_as("u_conc")
        self.assertEqual(c_conc.get("/api/dian/conciliaciones").status_code, 200)
        # Puede consultar su job aunque solo tenga di-conc/ver (sin di-dash)
        self.assertEqual(c_conc.get(f"/api/dian/job/{jid}").status_code, 200)

        # Usuario de parámetros (di-cia/editar) puede guardar compañías pero no PUC
        c_par = self._client_as("u_param")
        r_ok = c_par.put(
            "/api/dian/param/companias",
            json={"filas": [{"compania": "001", "nombre": "MARVAL TEST", "nit": "890205645", "factor": 1.0, "docs_factor": ""}]},
        )
        self.assertEqual(r_ok.status_code, 200, r_ok.get_data(as_text=True))
        self.assertEqual(c_par.put("/api/dian/param/puc", json={"filas": []}).status_code, 403)


class TestFase2ConcurrenciaYLocks(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="lh_f2_conc_")
        self._old_env = {
            k: os.environ.get(k)
            for k in ("MARVAL_LAKEHOUSE_MODE", "MARVAL_LOCAL_DATA_DIR", "MARVAL_LAKEHOUSE_TMP", "MARVAL_JOB_STALE_SEC")
        }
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

    def test_compactar_gestion_concurrente_sin_duplicados(self):
        import threading
        dim.iniciar()
        dim.guardar_conceptos([{"concepto": "PENDIENTE", "descripcion": "Pend"}], "qa")
        dim.gestion("890205645", "factura", ["FE1", "FE2", "FE3"], "Nota prueba", "qa", "", "PENDIENTE")

        # Mientras un hilo compacta, un segundo hilo concurrente es rechazado limpiamente sin duplicar filas
        entered = threading.Event()
        release = threading.Event()
        orig_wp = LH.write_partition

        def _slow_wp(*a, **kw):
            entered.set()
            release.wait(timeout=3.0)
            return orig_wp(*a, **kw)

        res_box = {}

        def _t1():
            with patch.object(LH, "write_partition", side_effect=_slow_wp):
                res_box["t1"] = dim.compactar_gestion()

        t1 = threading.Thread(target=_t1)
        t1.start()
        self.assertTrue(entered.wait(timeout=3.0))

        with self.assertRaises(ValueError):
            dim.compactar_gestion()

        release.set()
        t1.join(timeout=5.0)

        self.assertEqual(res_box["t1"]["compactadas"], 3)
        self.assertEqual(len(cc.zcql_fetch_all("di_gestion", "ROWID")), 0)
        self.assertEqual(LH.query_tuples("SELECT COUNT(*) FROM di_gestion_base", tablas=["di_gestion_base"])[0][0], 3)
        # Segunda ejecución posterior en reposo compacta 0 sin duplicar
        self.assertEqual(dim.compactar_gestion()["compactadas"], 0)
        self.assertEqual(LH.query_tuples("SELECT COUNT(*) FROM di_gestion_base", tablas=["di_gestion_base"])[0][0], 3)

    def test_eliminar_carga_respeta_lock_publicar(self):
        dim.iniciar()
        prov_xlsx = _xlsx_bytes(
            ["PREFIJO", "CONSECUTIVO", "TOTAL_FACTURA", "TOTAL_BASE_IMPONIBLE", "TIPO_DOCUMENTO", "CUFE", "NUMERO_IDENTIFICACION", "NOMBRE_COMPLETO", "FECHA_FACTURACION", "ESTADO_DIAN", "DESCRIPCION_DIAN", "ESTADO_FACTURA", "CANTIDAD_DE_VECES_RECHAZADA"],
            [["FE", "10", 1000, 1000, "FV", "c10", "9001", "CLI", "2026-01-10", "OK", "Aceptada", "Exitosa", 0]],
        )
        c = dim.importar("prov", [("p.xlsx", prov_xlsx)], "qa")["carga"]
        dim.publicar(c["id"], "qa")
        self.assertEqual(dim.cargas("prov")["en_base"], 1)

        # Con lock publicar:prov tomado, eliminar_carga falla limpiamente y no toca los datos
        self.assertTrue(lj.acquire_lock("publicar:prov", "otro_proceso", ttl_sec=60))
        try:
            with self.assertRaises(ValueError):
                dim.eliminar_carga(c["id"], "qa")
            self.assertEqual(dim.cargas("prov")["en_base"], 1)
        finally:
            lj.release_lock("publicar:prov", "otro_proceso")

        # Al liberar el lock, eliminar_carga opera con normalidad
        r = dim.eliminar_carga(c["id"], "qa")
        self.assertEqual(r["filas"], 1)
        self.assertEqual(dim.cargas("prov")["en_base"], 0)

    def test_asignar_usuario_solo_reescribe_compania_afectada(self):
        dim.iniciar()
        dim.guardar_companias(
            [
                {"compania": "001", "nombre": "CIA A", "nit": "890205645", "factor": 1.0, "docs_factor": "", "nombre_matriz": "MATRIZ A"},
                {"compania": "002", "nombre": "CIA B", "nit": "830012053", "factor": 1.0, "docs_factor": "", "nombre_matriz": "MATRIZ B"},
            ],
            "qa",
        )
        dim.guardar_usuarios(
            [
                {"usuario": "U_CART", "nombre": "User Cartera", "area": "CARTERA"},
                {"usuario": "U_CONT", "nombre": "User Conta", "area": "CONTABILIDAD"},
            ],
            "qa",
        )
        aux_xlsx = _xlsx_bytes(
            ["COMPANIA", "SUCURSAL", "CIUDAD", "CODIGO_CUENTA", "AN8", "DESCRIPCION_AN8", "FECHA", "LIBRO", "DESCRIPCION_CUENTA", "DOCUMENTO", "TIPO_DOCUMENTO", "PROYECTO", "DESCRIPCION_PROYECTO", "BATCH", "DESCRIPCION_BATCH", "CUENTA_CONTABLE", "INICIAL", "DEBITO", "CREDITO", "USUARIO_CREACION", "USUARIO_TRANSACCION"],
            [
                ["001", "01", "BGA", "413001", "10001", "9001 CLI A", "2026-01-15", "AA", "Ventas", "1", "RI", "P1", "T1", "B1", "A", "413001", 0, 0, 500000, "U_CART", "U_CART"],
                ["002", "01", "BGA", "413001", "10002", "9002 CLI B", "2026-01-16", "AA", "Ventas", "2", "RI", "P1", "T1", "B2", "B", "413001", 0, 0, 700000, "U_CART", "U_CART"],
            ],
        )
        c = dim.importar("aux", [("aux2.xlsx", aux_xlsx)], "qa")["carga"]
        dim.publicar(c["id"], "qa")
        dim.ejecutar(["890205645", "830012053"], "qa")

        from modulos.dian.schema import res_mov_bucket
        b_a = res_mov_bucket("890205645")
        b_b = res_mov_bucket("830012053")
        self.assertNotEqual(b_a, b_b)

        ent_antes = LH.refresh_manifest(force=True)
        ver_a0 = ent_antes[f"dian|di_res_mov|{b_a}"]["version"]
        ver_b0 = ent_antes[f"dian|di_res_mov|{b_b}"]["version"]

        mov_a = LH.query_tuples("SELECT aux_id FROM di_res_mov WHERE compania='890205645'", tablas=["di_res_mov"])[0][0]
        dim.asignar_usuario([mov_a], "U_CONT", "qa")

        ent_desp = LH.refresh_manifest(force=True)
        self.assertEqual(ent_desp[f"dian|di_res_mov|{b_a}"]["version"], ver_a0 + 1)
        self.assertEqual(ent_desp[f"dian|di_res_mov|{b_b}"]["version"], ver_b0)
        area_a = LH.query_tuples("SELECT area FROM di_res_mov WHERE aux_id=?", [mov_a], tablas=["di_res_mov"])[0][0]
        self.assertEqual(area_a, "CONTABILIDAD")

    def test_cruce_manual_y_quitar_propuestas_respetan_lock_ejecutar(self):
        dim.iniciar()
        dim.guardar_companias([{"compania": "001", "nombre": "CIA A", "nit": "890205645", "factor": 1.0, "docs_factor": ""}], "qa")
        dian_xlsx = _xlsx_bytes(
            ["Folio", "Prefijo", "NIT Emisor", "Total", "IVA", "Tipo de documento", "CUFE/CUDE", "Fecha Emisión", "NIT Receptor", "Nombre Receptor", "Estado", "Grupo"],
            [["101", "FE", "890205645", 500000, 0, "Factura electrónica", "c101", "2026-01-15", "9001", "CLI", "Aprobado", "Emitido"]],
        )
        aux_xlsx = _xlsx_bytes(
            ["COMPANIA", "SUCURSAL", "CIUDAD", "CODIGO_CUENTA", "AN8", "DESCRIPCION_AN8", "FECHA", "LIBRO", "DESCRIPCION_CUENTA", "DOCUMENTO", "TIPO_DOCUMENTO", "PROYECTO", "DESCRIPCION_PROYECTO", "BATCH", "DESCRIPCION_BATCH", "CUENTA_CONTABLE", "INICIAL", "DEBITO", "CREDITO", "USUARIO_CREACION", "USUARIO_TRANSACCION"],
            [["001", "01", "BGA", "413001", "10001", "9001 CLI", "2026-01-15", "AA", "Ventas", "1", "RI", "P1", "T1", "B1", "A", "413001", 0, 0, 500000, "U", "U"]],
        )
        for tipo, raw in (("dian", dian_xlsx), ("aux", aux_xlsx)):
            c = dim.importar(tipo, [(f"{tipo}.xlsx", raw)], "qa")["carga"]
            dim.publicar(c["id"], "qa")
        dim.ejecutar(["890205645"], "qa")
        mov_id = LH.query_tuples("SELECT id FROM di_aux LIMIT 1", tablas=["di_aux"])[0][0]

        jid_vivo = lj.create_job("ejecutar", "otro")
        owner_vivo = f"job:{jid_vivo}"
        self.assertTrue(lj.acquire_lock("ejecutar:890205645", owner_vivo, ttl_sec=60))
        try:
            with self.assertRaises(ValueError):
                dim.cruce_manual("890205645", "FE101", [mov_id], "qa", "Obs")
            with self.assertRaises(ValueError):
                dim.quitar_propuestas("890205645", "qa")
            # No se insertó nada en lh_manual mientras el lock estaba tomado
            self.assertEqual(len(cat.listar_manual("890205645")), 0)
        finally:
            lj.release_lock("ejecutar:890205645", owner_vivo)

        # Al soltar el lock, cruce_manual funciona; luego bloqueamos deshacer_manual con el job vivo y liberamos
        dim.cruce_manual("890205645", "FE101", [mov_id], "qa", "Obs")
        self.assertEqual(len(cat.listar_manual("890205645")), 1)
        self.assertTrue(lj.acquire_lock("ejecutar:890205645", owner_vivo, ttl_sec=60))
        try:
            with self.assertRaises(ValueError):
                dim.deshacer_manual("890205645", "FE101", "qa")
            self.assertEqual(len(cat.listar_manual("890205645")), 1)
        finally:
            lj.release_lock("ejecutar:890205645", owner_vivo)
        dim.deshacer_manual("890205645", "FE101", "qa")
        self.assertEqual(len(cat.listar_manual("890205645")), 0)

    def test_write_partition_fresco_y_job_stale_configurable(self):
        lh = lh_mod.LakehouseManager("f2mod", {"t_x": [("id", "BIGINT")]})
        lh.write_partition("t_x", "P1", [{"id": 1}])
        # Simular actualización externa de ws_manifest a versión 5 sin invalidar la caché L1 local
        rows = cc.zcql_query("SELECT ROWID FROM ws_manifest WHERE key_part='f2mod|t_x|P1' LIMIT 1", primary_table="ws_manifest")
        cc.update_row("ws_manifest", {"ROWID": rows[0]["ROWID"], "version": 5})

        r_next = lh.write_partition("t_x", "P1", [{"id": 2}], bump=False)
        self.assertEqual(r_next["version"], 6)
        self.assertEqual(len(cc.zcql_fetch_all("ws_manifest", "ROWID", where="key_part='f2mod|t_x|P1'")), 1)

        # Verificar MARVAL_JOB_STALE_SEC configurable (defecto 300, mínimo 120)
        os.environ.pop("MARVAL_JOB_STALE_SEC", None)
        self.assertEqual(lj.job_stale_default(), 300)
        os.environ["MARVAL_JOB_STALE_SEC"] = "420"
        self.assertEqual(lj.job_stale_default(), 420)
        os.environ["MARVAL_JOB_STALE_SEC"] = "30"
        self.assertEqual(lj.job_stale_default(), 120)


class TestFase3RendimientoYBucketing(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="lh_f3_perf_")
        self._old_env = {
            k: os.environ.get(k)
            for k in (
                "MARVAL_LAKEHOUSE_MODE",
                "MARVAL_LOCAL_DATA_DIR",
                "MARVAL_LAKEHOUSE_TMP",
                "MARVAL_DS_VER_TTL",
                "MARVAL_RES_MOV_BUCKETS",
            )
        }
        self._old_archivo = auth.ARCHIVO
        os.environ["MARVAL_LAKEHOUSE_MODE"] = "local"
        os.environ["MARVAL_LOCAL_DATA_DIR"] = self.tmp
        os.environ["MARVAL_LAKEHOUSE_TMP"] = os.path.join(self.tmp, "tmp_cache")
        os.environ["MARVAL_DS_VER_TTL"] = "2"
        os.environ["MARVAL_RES_MOV_BUCKETS"] = "8"
        auth.ARCHIVO = os.path.join(self.tmp, "usuarios.json")
        cc.reset_local_store()
        lh_mod.close_thread_duckdb()
        LH.invalidate_local()
        cat.invalidar_catalogos()
        gest.invalidar_gestion()
        cat.reset_seeded()
        from routes.dian_bp import clear_tablero_cache
        clear_tablero_cache()

    def tearDown(self):
        from routes.dian_bp import clear_tablero_cache
        clear_tablero_cache()
        auth.ARCHIVO = self._old_archivo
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

    def test_di_res_mov_bucketing_limita_archivos_y_aisla_companias_en_mismo_bucket(self):
        from modulos.dian.schema import replace_res_mov_compania, res_mov_bucket

        dim.iniciar()
        # 30 compañías distintas deben consolidarse en <= 8 particiones bucketizadas
        for idx in range(1, 31):
            comp = f"90000{idx:04d}"
            replace_res_mov_compania(
                comp,
                [{"aux_id": 10000 + idx, "compania": comp, "factura": "", "estado": "No facturado", "diferencia": 0.0, "etapa": "", "observacion": "", "area": "CARTERA"}],
                bump=False,
            )
        LH.bump_version()
        entries = LH.refresh_manifest(force=True)
        rm_parts = [e["particion"] for e in entries.values() if e["tabla"] == "di_res_mov"]
        self.assertLessEqual(len(rm_parts), 8)
        self.assertGreater(len(rm_parts), 1)
        self.assertEqual(LH.query_tuples("SELECT COUNT(*) FROM di_res_mov", tablas=["di_res_mov"])[0][0], 30)

        # Dos compañías que colisionan en el mismo bucket (890205645 y 900111222 -> b5)
        self.assertEqual(res_mov_bucket("890205645"), res_mov_bucket("900111222"))
        dim.guardar_companias(
            [
                {"compania": "001", "nombre": "CIA 1", "nit": "890205645", "factor": 1.0, "docs_factor": ""},
                {"compania": "002", "nombre": "CIA 2", "nit": "900111222", "factor": 1.0, "docs_factor": ""},
            ],
            "qa",
        )
        dim.guardar_usuarios(
            [
                {"usuario": "U_CART", "nombre": "Cartera", "area": "CARTERA"},
                {"usuario": "U_CONT", "nombre": "Contabilidad", "area": "CONTABILIDAD"},
            ],
            "qa",
        )
        aux_xlsx = _xlsx_bytes(
            ["COMPANIA", "SUCURSAL", "CIUDAD", "CODIGO_CUENTA", "AN8", "DESCRIPCION_AN8", "FECHA", "LIBRO", "DESCRIPCION_CUENTA", "DOCUMENTO", "TIPO_DOCUMENTO", "PROYECTO", "DESCRIPCION_PROYECTO", "BATCH", "DESCRIPCION_BATCH", "CUENTA_CONTABLE", "INICIAL", "DEBITO", "CREDITO", "USUARIO_CREACION", "USUARIO_TRANSACCION"],
            [
                ["001", "01", "BGA", "413001", "10001", "9001 A", "2026-01-15", "AA", "V", "1", "RI", "P1", "T1", "B1", "A", "413001", 0, 0, 500000, "U_CART", "U_CART"],
                ["002", "01", "BGA", "413001", "10002", "9002 B", "2026-01-16", "AA", "V", "2", "RI", "P1", "T1", "B2", "B", "413001", 0, 0, 600000, "U_CART", "U_CART"],
            ],
        )
        c = dim.importar("aux", [("aux_col.xlsx", aux_xlsx)], "qa")["carga"]
        dim.publicar(c["id"], "qa")
        dim.ejecutar(["890205645", "900111222"], "qa")

        mov_1 = LH.query_tuples("SELECT aux_id FROM di_res_mov WHERE compania='890205645'", tablas=["di_res_mov"])[0][0]
        mov_2 = LH.query_tuples("SELECT aux_id FROM di_res_mov WHERE compania='900111222'", tablas=["di_res_mov"])[0][0]
        # Asignar usuario SOLO al movimiento de 890205645 NO debe alterar el área de 900111222 aunque compartan bucket
        dim.asignar_usuario([mov_1], "U_CONT", "qa")
        a1 = LH.query_tuples("SELECT area FROM di_res_mov WHERE aux_id=?", [mov_1], tablas=["di_res_mov"])[0][0]
        a2 = LH.query_tuples("SELECT area FROM di_res_mov WHERE aux_id=?", [mov_2], tablas=["di_res_mov"])[0][0]
        self.assertEqual(a1, "CONTABILIDAD")
        self.assertEqual(a2, "CARTERA")

    def test_get_ds_version_ttl_cache_e_invalidacion_inmediata(self):
        dim.iniciar()
        LH.invalidate_local()
        calls = []
        orig_cg = cc.cache_get

        def _spy_cg(key, **kw):
            calls.append(key)
            return orig_cg(key, **kw)

        with patch.object(cc, "cache_get", side_effect=_spy_cg):
            v1 = LH.get_ds_version()
            for _ in range(9):
                self.assertEqual(LH.get_ds_version(), v1)
        ds_calls = [k for k in calls if k.endswith(":ds_ver")]
        self.assertEqual(len(ds_calls), 1, f"Se esperaba 1 cache_get para ds_ver, hubo {len(ds_calls)}")

        # Al hacer bump_ds_version, el cambio se refleja al instante sin espera de TTL y actualiza firma_estado
        f_antes = LH.firma_estado()
        v2 = LH.bump_ds_version()
        self.assertNotEqual(v1, v2)
        with patch.object(cc, "cache_get", side_effect=_spy_cg):
            self.assertEqual(LH.get_ds_version(), v2)
        self.assertNotEqual(LH.firma_estado(), f_antes)

    def test_detalle_compania_elimina_n_plus_1_en_no_transmitidas(self):
        from modulos.dian.schema import replace_res_mov_compania

        dim.iniciar()
        dim.guardar_companias([{"compania": "001", "nombre": "CIA BATCH", "nit": "890205645", "factor": 1.0, "docs_factor": ""}], "qa")
        # 25 movimientos con facturas no presentes en di_dian; 10 sí están en di_prov (no transmitidas)
        aux_rows = []
        rm_rows = []
        for i in range(1, 26):
            aux_rows.append({
                "id": i, "carga_id": "1", "compania": "00001", "sucursal": "01", "ciudad": "BGA",
                "codigo_cuenta": "413001", "an8": "1001", "descripcion_an8": "9001 CLI",
                "fecha": "2026-01-15", "libro": "AA", "descripcion_cuenta": "Ventas",
                "documento": str(i), "tipo_documento": "RI", "proyecto": "P1", "descripcion_proyecto": "T1",
                "batch": f"B{i}", "descripcion_batch": "Mov", "cuenta_contable": "413001",
                "inicial": 0.0, "debito": 0.0, "credito": 100000.0, "usuario": "U", "mes": "2026-01",
            })
            rm_rows.append({
                "aux_id": i, "compania": "890205645", "factura": f"NT{i:03d}", "estado": "No facturado",
                "diferencia": 0.0, "etapa": "", "observacion": "", "area": "",
            })
        prov_rows = [
            {
                "carga_id": "2", "factura": f"NT{i:03d}", "prefijo": "NT", "consecutivo": f"{i:03d}",
                "total": 100000.0, "base": 100000.0, "tipo_doc": "FV", "cufe": f"c{i}",
                "nit": "9001", "nombre": f"CLIENTE {i}", "fecha": "2026-01-15",
                "estado_dian": "NO_TX", "descripcion_dian": "No transmitida", "estado_factura": "Pendiente", "rechazos": 0,
            }
            for i in range(1, 11)
        ]
        LH.write_partition("di_aux", "2026-01", aux_rows, bump=False)
        LH.write_partition("di_prov", "all", prov_rows, bump=False)
        replace_res_mov_compania("890205645", rm_rows, bump=True)

        q_count = [0]
        orig_qd = LH.query_dicts
        orig_qt = LH.query_tuples

        def _spy_qd(*a, **kw):
            q_count[0] += 1
            return orig_qd(*a, **kw)

        def _spy_qt(*a, **kw):
            q_count[0] += 1
            return orig_qt(*a, **kw)

        with patch.object(LH, "query_dicts", side_effect=_spy_qd), patch.object(LH, "query_tuples", side_effect=_spy_qt):
            det = dim.detalle_compania("890205645")

        # Con 25 facturas no transmitidas, el conteo de queries debe permanecer constante O(1) (<=10, no 50+ N+1)
        self.assertLessEqual(q_count[0], 10, f"detalle_compania ejecutó {q_count[0]} queries (posible regresión N+1)")
        solo_prov = [f for f in det["facturas"] if f.get("proveedor") == "Solo en proveedor"]
        self.assertEqual(len(solo_prov), 10)
        self.assertEqual(sorted(f["factura"] for f in solo_prov), [f"NT{i:03d}" for i in range(1, 11)])

    def test_tablero_http_cache_gzip_invalidacion_y_async_singleflight(self):
        import gzip
        import json
        import threading
        from app import app
        from routes import dian_bp

        auth.guardar_usuario("admin", "Admin", "admin", {}, True, "clave123")
        dim.iniciar()
        dim.guardar_companias([{"compania": "001", "nombre": "CIA GZIP", "nit": "890205645", "factor": 1.0, "docs_factor": ""}], "qa")
        aux_xlsx = _xlsx_bytes(
            ["COMPANIA", "SUCURSAL", "CIUDAD", "CODIGO_CUENTA", "AN8", "DESCRIPCION_AN8", "FECHA", "LIBRO", "DESCRIPCION_CUENTA", "DOCUMENTO", "TIPO_DOCUMENTO", "PROYECTO", "DESCRIPCION_PROYECTO", "BATCH", "DESCRIPCION_BATCH", "CUENTA_CONTABLE", "INICIAL", "DEBITO", "CREDITO", "USUARIO_CREACION", "USUARIO_TRANSACCION"],
            [["001", "01", "BGA", "413001", "10001", "9001 CLI", "2026-01-15", "AA", "Ventas", "1", "RI", "P1", "T1", "B1", "A", "413001", 0, 0, 500000, "U", "U"]],
        )
        c_aux = dim.importar("aux", [("a.xlsx", aux_xlsx)], "qa")["carga"]
        dim.publicar(c_aux["id"], "qa")
        dim.ejecutar(["890205645"], "qa")

        client = app.test_client()
        with client.session_transaction() as sess:
            sess["usuario"] = "admin"
            sess["dia"] = time.strftime("%Y-%m-%d")

        # 1. Primera llamada con Accept-Encoding: gzip retorna payload comprimido válido
        r1 = client.get("/api/dian?mes=2026-01", headers={"Accept-Encoding": "gzip"})
        self.assertEqual(r1.status_code, 200)
        self.assertEqual(r1.headers.get("Content-Encoding"), "gzip")
        self.assertIn("Accept-Encoding", r1.headers.get("Vary", ""))
        body1 = json.loads(gzip.decompress(r1.data).decode("utf-8"))
        self.assertIn("kpi", body1)

        # 2. Segunda llamada con misma firma sirve desde caché L1 sin invocar dim.tablero
        with patch.object(dim, "tablero", side_effect=AssertionError("No debe recalcular en cache hit")):
            r2 = client.get("/api/dian?mes=2026-01", headers={"Accept-Encoding": "gzip"})
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(r2.data, r1.data)

        # 3. Mutar estado invalida la firma y fuerza recálculo en la siguiente consulta
        dim.guardar_conceptos([{"concepto": "NUEVO CONCEPTO", "descripcion": "Test"}], "qa")
        llamadas = [0]
        orig_tab = dim.tablero

        def _spy_tab(*a, **kw):
            llamadas[0] += 1
            return orig_tab(*a, **kw)

        with patch.object(dim, "tablero", side_effect=_spy_tab):
            r3 = client.get("/api/dian?mes=2026-01")
        self.assertEqual(r3.status_code, 200)
        self.assertEqual(llamadas[0], 1)

        # 4. Modo ?async=1 con single-flight: devuelve 202 mientras corre y ejecuta dim.tablero una sola vez
        dian_bp.clear_tablero_cache()
        started = threading.Event()
        release = threading.Event()
        sf_calls = [0]

        def _slow_tab(*a, **kw):
            sf_calls[0] += 1
            started.set()
            release.wait(timeout=3.0)
            return orig_tab(*a, **kw)

        with patch.object(dian_bp, "_TAB_ASYNC_WAIT_SEC", 0.05), patch.object(dim, "tablero", side_effect=_slow_tab):
            r_p1 = client.get("/api/dian?mes=2026-01&async=1")
            self.assertEqual(r_p1.status_code, 202)
            self.assertTrue(r_p1.get_json()["pendiente"])
            self.assertTrue(started.wait(timeout=2.0))
            # Segundo poll mientras corre el cálculo: comparte single-flight (no dispara otro cómputo)
            r_p2 = client.get("/api/dian?mes=2026-01&async=1")
            self.assertEqual(r_p2.status_code, 202)
            release.set()
            # Esperar a que termine el worker y confirmar 200 + 1 sola ejecución de dim.tablero
            r_fin = None
            for _ in range(40):
                r_fin = client.get("/api/dian?mes=2026-01&async=1", headers={"Accept-Encoding": "gzip"})
                if r_fin.status_code == 200:
                    break
                time.sleep(0.05)
        self.assertEqual(r_fin.status_code, 200)
        self.assertEqual(sf_calls[0], 1)


class TestFase4DuckDbMemoriaCompartida(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="lh_f4_mem_")
        self._old_env = {
            k: os.environ.get(k)
            for k in (
                "MARVAL_LAKEHOUSE_MODE",
                "MARVAL_LOCAL_DATA_DIR",
                "MARVAL_LAKEHOUSE_TMP",
                "MARVAL_DUCKDB_MEM",
                "MARVAL_DUCKDB_THREADS",
            )
        }
        os.environ["MARVAL_LAKEHOUSE_MODE"] = "local"
        os.environ["MARVAL_LOCAL_DATA_DIR"] = self.tmp
        os.environ["MARVAL_LAKEHOUSE_TMP"] = os.path.join(self.tmp, "tmp_cache")
        os.environ["MARVAL_DUCKDB_MEM"] = "384MB"
        os.environ["MARVAL_DUCKDB_THREADS"] = "2"
        cc.reset_local_store()
        lh_mod.reset_duckdb_root()
        LH.invalidate_local()

    def tearDown(self):
        lh_mod.reset_duckdb_root()
        cc.reset_local_store()
        LH.invalidate_local()
        for k, v in self._old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_duckdb_raiz_compartida_techo_global_y_aislamiento_8_hilos(self):
        import concurrent.futures

        lh = lh_mod.LakehouseManager("f4mod", {"t_part": [("id", "BIGINT"), ("grupo", "VARCHAR")]})
        for g in range(8):
            lh.write_partition("t_part", f"G{g}", [{"id": g * 100 + i, "grupo": f"G{g}"} for i in range(5)], bump=False)
        lh.bump_version()

        root_ids = set()
        cursor_ids = set()
        mem_settings = set()

        def _worker(idx: int):
            try:
                con = lh_mod.get_duckdb()
                root_ids.add(id(lh_mod._DUCK_ROOT))
                cursor_ids.add(id(con))
                ml = str(con.execute("SELECT current_setting('memory_limit')").fetchone()[0])
                mem_settings.add(ml)
                # Cada hilo vincula una partición distinta y una small_table distinta simultáneamente
                st = {"tmp_tag": ([{"grupo": f"G{idx}", "tag": f"TAG_{idx}"}], [("grupo", "VARCHAR"), ("tag", "VARCHAR")])}
                for _ in range(3):
                    rows = lh.query_dicts(
                        "SELECT p.grupo, t.tag, COUNT(*) AS n FROM t_part p JOIN tmp_tag t ON t.grupo = p.grupo GROUP BY 1, 2",
                        tablas=["t_part"],
                        particiones_por_tabla={"t_part": [f"G{idx}"]},
                        small_tables=st,
                    )
                    assert len(rows) == 1 and rows[0]["grupo"] == f"G{idx}" and rows[0]["tag"] == f"TAG_{idx}" and rows[0]["n"] == 5, rows
                return idx
            finally:
                lh_mod.close_thread_duckdb()

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            done = list(pool.map(_worker, range(8)))

        self.assertEqual(sorted(done), list(range(8)))
        self.assertEqual(len(root_ids), 1, "Los 8 hilos deben compartir una única instancia raíz _DUCK_ROOT")
        self.assertGreaterEqual(len(cursor_ids), 2, "Cada hilo debe usar su propio cursor aislado")
        # Verificar que el memory_limit global aplicado corresponde a 384 MiB / MB
        self.assertEqual(len(mem_settings), 1)
        ml_val = next(iter(mem_settings)).upper()
        self.assertTrue("384" in ml_val or "366" in ml_val, f"memory_limit inesperado: {ml_val}")

        # Cambiar MARVAL_DUCKDB_MEM dinámicamente debe re-inicializar la raíz y entregar nuevo cursor
        old_root_id = id(lh_mod._DUCK_ROOT)
        os.environ["MARVAL_DUCKDB_MEM"] = "256MB"
        con2 = lh_mod.get_duckdb()
        self.assertNotEqual(id(lh_mod._DUCK_ROOT), old_root_id)
        ml2 = str(con2.execute("SELECT current_setting('memory_limit')").fetchone()[0]).upper()
        self.assertTrue("256" in ml2 or "244" in ml2, f"memory_limit actualizado inesperado: {ml2}")

    def test_config_despliegue_rss_y_alcance_migracion(self):
        import json
        import sqlite3
        from modulos.dian import migrador as mig

        with open(os.path.join(ROOT, "catalyst.json"), encoding="utf-8") as f:
            cat_cfg = json.load(f)
        self.assertEqual(cat_cfg["appsail"][0]["name"], "workspace-dian-dev2")

        with open(os.path.join(ROOT, "app-config.json"), encoding="utf-8") as f:
            app_cfg = json.load(f)
        self.assertEqual(app_cfg["memory"], 2048)
        env = app_cfg["env_variables"]
        self.assertEqual(env["MARVAL_DUCKDB_MEM"], "384MB")
        self.assertEqual(env["MARVAL_DS_VER_TTL"], "2")
        self.assertEqual(env["MARVAL_RES_MOV_BUCKETS"], "8")
        self.assertEqual(env["MARVAL_JOB_STALE_SEC"], "300")

        # rss_mb debe reportar memoria real > 0 tanto en Linux como en Windows
        self.assertGreater(cc.rss_mb(), 0.0)

        # Migración reporta explícitamente reemplazo_completo
        db_p = os.path.join(self.tmp, "mini_f4.db")
        con = sqlite3.connect(db_p)
        con.executescript("""
            CREATE TABLE di_aux(id INTEGER, carga_id INTEGER, compania TEXT, sucursal TEXT, ciudad TEXT, codigo_cuenta TEXT, an8 TEXT, descripcion_an8 TEXT, fecha TEXT, libro TEXT, descripcion_cuenta TEXT, documento TEXT, tipo_documento TEXT, proyecto TEXT, descripcion_proyecto TEXT, batch TEXT, descripcion_batch TEXT, cuenta_contable TEXT, inicial REAL, debito REAL, credito REAL, usuario TEXT, mes TEXT);
            INSERT INTO di_aux VALUES(1, 1, '00001', '', '', '', '', '', '2026-01-10', 'AA', '', '', '', '', '', '', '', '4130', 0, 0, 1000, 'U', '2026-01');
        """)
        con.close()
        ana = mig.analizar_migracion(db_p)
        self.assertEqual(ana["alcance_migracion"], "reemplazo_completo")
        self.assertEqual(ana["politica_existentes"], "reemplazar")
        res = mig.migrar_desde_sqlite(db_p)
        self.assertEqual(res["alcance_migracion"], "reemplazo_completo")

    def test_rows_to_dataframe_sin_stringdtype_compatible_duckdb_122(self):
        import pandas as pd

        schema = [("id", "BIGINT"), ("valor", "DOUBLE"), ("texto", "VARCHAR")]
        for sample in ([], [{"id": 1, "valor": 12.5, "texto": "FACT-001"}]):
            df = lh_mod._rows_to_dataframe(sample, schema)
            self.assertEqual(str(df["id"].dtype), "int64")
            self.assertEqual(str(df["valor"].dtype), "float64")
            self.assertEqual(str(df["texto"].dtype), "object")
            for col, dt in df.dtypes.items():
                self.assertNotEqual(str(dt), "str", f"Columna {col} usa StringDtype incompatible con DuckDB 1.2.2")
                self.assertFalse(isinstance(dt, pd.StringDtype), f"Columna {col} usa StringDtype incompatible con DuckDB 1.2.2")

    def test_mantenimiento_tolera_updated_at_y_expires_at_en_formato_fecha_legacy(self):
        from app import app

        old_arch = auth.ARCHIVO
        auth.ARCHIVO = os.path.join(self.tmp, "usuarios_m.json")
        try:
            auth.guardar_usuario("admin", "Admin", "admin", {}, True, "clave123")
            # Insertar un job legacy con updated_at en texto YYYY-MM-DD HH:MM:SS y otro Lakehouse con epoch numérico
            cc.insert_row("di_jobs", {"job_id": "legacy_job", "tipo": "ejecutar", "estado": "Completado", "progreso": 100, "resultado_json": "{}", "error": "", "usuario": "qa", "updated_at": "2026-12-02 14:36:24"})
            cc.insert_row("di_jobs", {"job_id": "lh_job", "tipo": "migrar_db", "estado": "Completado", "progreso": 100, "resultado_json": "{}", "error": "", "usuario": "qa", "updated_at": str(int(time.time()))})
            cc.insert_row("di_locks", {"recurso_key": "ejecutar:legacy", "owner_job_id": "old", "expires_at": "2026-12-01 10:00:00"})

            self.assertGreater(lj.parse_epoch("2026-12-02 14:36:24"), 0)
            self.assertEqual(lj.parse_epoch("1796237715"), 1796237715)
            self.assertEqual(lj.parse_epoch(""), 0)

            client = app.test_client()
            with client.session_transaction() as sess:
                sess["usuario"] = "admin"
                sess["dia"] = time.strftime("%Y-%m-%d")
            r = client.get("/api/dian/dm/mantenimiento")
            self.assertEqual(r.status_code, 200, r.get_data(as_text=True))
            body = r.get_json()
            self.assertTrue(body["ok"])
            self.assertEqual(len(body["jobs"]), 2)
            self.assertGreater(body["rss_mb"], 0.0)
        finally:
            auth.ARCHIVO = old_arch


if __name__ == "__main__":
    unittest.main()
