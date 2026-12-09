"""Esquema tipado del módulo DIAN en Catalyst Lakehouse (Parquet en Stratus + Data Store ligero)."""
import os
import zlib
from typing import Any, Dict, List, Sequence, Tuple

from core import catalyst_client as cc
from core import locks_jobs as lj
from core.lakehouse import LakehouseManager

# ------------------------------------------------------------------ Tablas pesadas en Stratus (Parquet ZSTD)
PARQUET_SCHEMAS: Dict[str, List[Tuple[str, str]]] = {
    "di_aux": [
        ("id", "BIGINT"),
        ("carga_id", "VARCHAR"),
        ("compania", "VARCHAR"),
        ("sucursal", "VARCHAR"),
        ("ciudad", "VARCHAR"),
        ("codigo_cuenta", "VARCHAR"),
        ("an8", "VARCHAR"),
        ("descripcion_an8", "VARCHAR"),
        ("fecha", "VARCHAR"),
        ("libro", "VARCHAR"),
        ("descripcion_cuenta", "VARCHAR"),
        ("documento", "VARCHAR"),
        ("tipo_documento", "VARCHAR"),
        ("proyecto", "VARCHAR"),
        ("descripcion_proyecto", "VARCHAR"),
        ("batch", "VARCHAR"),
        ("descripcion_batch", "VARCHAR"),
        ("cuenta_contable", "VARCHAR"),
        ("inicial", "DOUBLE"),
        ("debito", "DOUBLE"),
        ("credito", "DOUBLE"),
        ("usuario", "VARCHAR"),
        ("mes", "VARCHAR"),
    ],
    "di_res_mov": [
        ("aux_id", "BIGINT"),
        ("compania", "VARCHAR"),
        ("factura", "VARCHAR"),
        ("estado", "VARCHAR"),
        ("diferencia", "DOUBLE"),
        ("etapa", "VARCHAR"),
        ("observacion", "VARCHAR"),
        ("area", "VARCHAR"),
    ],
    "di_dian": [
        ("id", "BIGINT"),
        ("carga_id", "VARCHAR"),
        ("compania", "VARCHAR"),
        ("factura", "VARCHAR"),
        ("tipo_doc", "VARCHAR"),
        ("cufe", "VARCHAR"),
        ("prefijo", "VARCHAR"),
        ("folio", "VARCHAR"),
        ("fecha", "VARCHAR"),
        ("nit", "VARCHAR"),
        ("receptor", "VARCHAR"),
        ("iva", "DOUBLE"),
        ("total", "DOUBLE"),
        ("valor", "DOUBLE"),
        ("estado", "VARCHAR"),
        ("grupo", "VARCHAR"),
    ],
    "di_res_fact": [
        ("compania", "VARCHAR"),
        ("factura", "VARCHAR"),
        ("fecha", "VARCHAR"),
        ("mes", "VARCHAR"),
        ("nit", "VARCHAR"),
        ("receptor", "VARCHAR"),
        ("tipo_doc", "VARCHAR"),
        ("valor_dian", "DOUBLE"),
        ("esperado", "DOUBLE"),
        ("libros", "DOUBLE"),
        ("diferencia", "DOUBLE"),
        ("estado", "VARCHAR"),
        ("etapa", "VARCHAR"),
        ("observacion", "VARCHAR"),
        ("n_mov", "INTEGER"),
        ("usuario", "VARCHAR"),
        ("area", "VARCHAR"),
        ("proveedor", "VARCHAR"),
    ],
    "di_erp": [
        ("id", "BIGINT"),
        ("carga_id", "VARCHAR"),
        ("compania", "VARCHAR"),
        ("factura", "VARCHAR"),
        ("prefijo", "VARCHAR"),
        ("consecutivo", "VARCHAR"),
        ("batch", "VARCHAR"),
        ("an8", "VARCHAR"),
        ("cliente", "VARCHAR"),
        ("hc", "VARCHAR"),
        ("proyecto", "VARCHAR"),
        ("fecha", "VARCHAR"),
        ("iva", "DOUBLE"),
        ("total", "DOUBLE"),
        ("tipo_doc", "VARCHAR"),
        ("estado_fe", "VARCHAR"),
        ("usuario", "VARCHAR"),
    ],
    "di_prov": [
        ("factura", "VARCHAR"),
        ("carga_id", "VARCHAR"),
        ("prefijo", "VARCHAR"),
        ("consecutivo", "VARCHAR"),
        ("tipo_doc", "VARCHAR"),
        ("cufe", "VARCHAR"),
        ("nit", "VARCHAR"),
        ("nombre", "VARCHAR"),
        ("total", "DOUBLE"),
        ("base", "DOUBLE"),
        ("fecha", "VARCHAR"),
        ("estado_dian", "VARCHAR"),
        ("descripcion_dian", "VARCHAR"),
        ("estado_factura", "VARCHAR"),
        ("rechazos", "INTEGER"),
    ],
    "di_gestion_base": [
        ("id", "BIGINT"),
        ("compania", "VARCHAR"),
        ("tipo", "VARCHAR"),
        ("clave", "VARCHAR"),
        ("area", "VARCHAR"),
        ("texto", "VARCHAR"),
        ("usuario", "VARCHAR"),
        ("creado_en", "VARCHAR"),
        ("causal", "VARCHAR"),
        ("concepto", "VARCHAR"),
    ],
}

# Esquemas para registrar las tablas ligeras de Data Store como vistas DuckDB en < 5 ms
SMALL_VIEW_SCHEMAS: Dict[str, List[Tuple[str, str]]] = {
    "di_manual": [
        ("aux_id", "BIGINT"),
        ("compania", "VARCHAR"),
        ("factura", "VARCHAR"),
        ("usuario", "VARCHAR"),
        ("creado_en", "VARCHAR"),
        ("observacion", "VARCHAR"),
        ("factor", "DOUBLE"),
    ],
    "di_usu_manual": [
        ("aux_id", "BIGINT"),
        ("usuario", "VARCHAR"),
        ("asignado_por", "VARCHAR"),
        ("asignado_en", "VARCHAR"),
    ],
}

# Tablas ligeras requeridas en Catalyst Data Store (< 2.500 filas totales en todo el proyecto)
REQUIRED_DATASTORE_SCHEMA: Dict[str, List[str]] = {
    # 3 tablas nuevas ligeras para Lakehouse (sin FK hacia di_aux.ROWID)
    "ws_manifest": ["key_part", "modulo", "tabla", "particion", "object_key", "version", "row_count", "meta_json", "updated_at"],
    "lh_manual": ["aux_id", "compania", "factura", "usuario", "creado_en", "observacion", "factor"],
    "lh_usu_manual": ["aux_id", "usuario", "asignado_por", "asignado_en"],
    # Tablas ligeras ya existentes reutilizadas del proyecto Cartera-pruebas
    "di_usuarios": ["usuario", "nombre", "area", "actualizado_por", "actualizado_en"],
    "di_companias": ["compania", "nombre", "nit", "factor", "docs_factor", "nombre_matriz", "actualizado_por", "actualizado_en"],
    "di_puc": ["codigo", "nombre", "nivel", "actualizado_por", "actualizado_en"],
    "di_conceptos": ["concepto", "descripcion", "orden", "actualizado_por", "actualizado_en"],
    "di_fiscal": ["key_fiscal", "prefijo", "compania", "descripcion", "pct_ajuste", "no_facturable", "depurar", "actualizado_por", "actualizado_en"],
    "di_fiscal_aj": ["key_aj", "unidad", "periodo", "compania", "cuenta", "aumento", "ajuste", "observacion", "usuario", "fecha"],
    "di_reglas": ["clave", "valor"],
    "di_cargas": ["tipo", "archivo", "usuario", "cargado_en", "n", "companias", "meses", "avisos", "estado", "stage_key", "stratus_keys", "eliminado_por", "eliminado_en", "publicado_por", "publicado_en"],
    "di_runs": ["run_id", "compania", "usuario", "ejecutado_en", "resumen", "estado"],
    "di_gestion": ["compania", "tipo", "clave", "area", "texto", "usuario", "creado_en", "causal", "concepto", "batch_uuid"],
    "di_locks": ["recurso_key", "owner_job_id", "expires_at"],
    "di_jobs": ["job_id", "tipo", "estado", "progreso", "resultado_json", "error", "usuario", "updated_at"],
    "ws_usuarios": ["email", "prefijo", "nombre", "rol", "cargo", "area", "activo", "permisos_json", "catalyst_user_id", "ultimo_ingreso", "actualizado_por", "actualizado_en"],
}

# Instancia singleton del motor Lakehouse para el módulo DIAN
LH = LakehouseManager("dian", PARQUET_SCHEMAS)


def res_mov_buckets_count() -> int:
    """Cantidad de buckets deterministas para di_res_mov (MARVAL_RES_MOV_BUCKETS; defecto 8, evita micro-archivos)."""
    try:
        return max(1, min(32, int(os.environ.get("MARVAL_RES_MOV_BUCKETS", "8"))))
    except ValueError:
        return 8


def res_mov_bucket(comp: str) -> str:
    """Asigna deterministamente una compañía/unidad a su bucket de di_res_mov (`b0`..`bN-1`)."""
    n = res_mov_buckets_count()
    idx = zlib.crc32(str(comp or "").strip().encode("utf-8")) % n
    return f"b{idx}"


def replace_res_mov_compania(
    comp: str,
    new_rows: Sequence[Dict[str, Any]],
    bump: bool = False,
    headers_snapshot=None,
) -> Dict[str, Any]:
    """Reemplaza atómicamente las filas de `comp` dentro de su bucket de `di_res_mov` bajo lock corto por bucket."""
    hs = headers_snapshot or cc.capture_request_headers()
    b = res_mov_bucket(comp)
    with lj.with_lock(
        f"bucket:di_res_mov:{b}",
        wait_sec=15.0,
        busy_msg="Otro proceso está guardando movimientos en el mismo segmento. Intente en unos segundos.",
        headers_snapshot=hs,
    ):
        LH.refresh_manifest(force=True, headers_snapshot=hs)
        otras = LH.query_dicts(
            "SELECT * FROM di_res_mov WHERE compania<>?",
            [comp],
            tablas=["di_res_mov"],
            particiones_por_tabla={"di_res_mov": [b]},
            headers_snapshot=hs,
        )
        merged = otras + list(new_rows)
        return LH.write_partition("di_res_mov", b, merged, bump=bump, headers_snapshot=hs)


def verificar_esquema(headers_snapshot=None) -> Dict[str, Any]:
    """Valida tablas ligeras en Data Store, bucket Stratus, segmento Cache y estadísticas Lakehouse."""
    if not cc.is_catalyst_mode():
        return {
            "ok": True,
            "mode": "local",
            "tables_ok": len(REQUIRED_DATASTORE_SCHEMA),
            "tables_total": len(REQUIRED_DATASTORE_SCHEMA),
            "missing_tables": [],
            "missing_columns": {},
            "stratus_ok": True,
            "cache_ok": True,
            "lakehouse": LH.stats(headers_snapshot=headers_snapshot),
        }

    app = cc.get_app(headers_snapshot)
    ds = app.datastore()
    tables = ds.get_all_tables() or []
    by_name: Dict[str, Any] = {}
    for t in tables:
        td = t.to_dict() if hasattr(t, "to_dict") else (t if isinstance(t, dict) else {})
        name = td.get("table_name") or getattr(t, "_identifier", None)
        if name:
            by_name[str(name)] = t

    missing_tables: List[str] = []
    missing_columns: Dict[str, List[str]] = {}
    ok_tables = 0
    for tname, req_cols in REQUIRED_DATASTORE_SCHEMA.items():
        if tname not in by_name:
            missing_tables.append(tname)
            continue
        cols = {c.get("column_name") for c in (by_name[tname].get_all_columns() or [])}
        miss = [c for c in req_cols if c not in cols]
        if miss:
            missing_columns[tname] = miss
        else:
            ok_tables += 1

    stratus_ok, stratus_err = False, ""
    try:
        app.stratus().bucket(cc.stratus_bucket_name()).get_details()
        stratus_ok = True
    except Exception as exc:
        stratus_err = str(exc)

    cache_ok, cache_err = False, ""
    try:
        segs = [s.to_dict().get("segment_name") for s in (app.cache().get_all_segment() or [])]
        cache_ok = cc.cache_segment_name() in segs
        if not cache_ok:
            cache_err = f"No se encontró el segmento '{cc.cache_segment_name()}'"
    except Exception as exc:
        cache_err = str(exc)

    return {
        "ok": not missing_tables and not missing_columns and stratus_ok and cache_ok,
        "mode": "catalyst",
        "tables_ok": ok_tables,
        "tables_total": len(REQUIRED_DATASTORE_SCHEMA),
        "missing_tables": missing_tables,
        "missing_columns": missing_columns,
        "stratus_ok": stratus_ok,
        "stratus_error": stratus_err,
        "cache_ok": cache_ok,
        "cache_error": cache_err,
        "lakehouse": LH.stats(headers_snapshot=headers_snapshot) if not missing_tables else {},
    }
