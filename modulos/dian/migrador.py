"""Migrador limpio y directo: dian.db (SQLite) → Catalyst Lakehouse (Parquet ZSTD en Stratus + Data Store ligero)."""
import json
import sqlite3
import time
from collections import defaultdict
from typing import Any, Dict, List, Optional

from core import catalyst_client as cc
from modulos.dian import catalogos as cat
from modulos.dian import dominio as dom
from modulos.dian import gestion as gest
from modulos.dian.schema import LH, res_mov_bucket


def _sqlite_tables(con: sqlite3.Connection) -> set:
    return {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def _unidades_sqlite(con: sqlite3.Connection, ts: set):
    """Mapeo codigo->unidad, unidad->nombre y unidad->[codigos] desde el SQLite fuente."""
    c2u: Dict[str, str] = {}
    nom: Dict[str, str] = {}
    cods: Dict[str, List[str]] = defaultdict(list)
    if "di_companias" in ts:
        for r in con.execute("SELECT * FROM di_companias"):
            co = str(r["compania"] or "")
            if not co:
                continue
            nit_ = str(r["nit"] or "")
            u = dom.canon_nit(nit_) if nit_ else co
            c2u[co] = u
            cods[u].append(co)
            nm = (str(r["nombre_matriz"] or "") if "nombre_matriz" in r.keys() else "") or str(r["nombre"] or "")
            if nm and not nom.get(u):
                nom[u] = nm
    for tbl in ("di_aux", "di_erp"):
        if tbl in ts:
            for (co,) in con.execute(f"SELECT DISTINCT compania FROM {tbl}"):
                co_s = str(co or "")
                if co_s and co_s not in c2u:
                    c2u[co_s] = co_s
                    cods[co_s].append(co_s)
                    nom.setdefault(co_s, "")
    if "di_dian" in ts:
        for (co,) in con.execute("SELECT DISTINCT compania FROM di_dian"):
            co_s = str(co or "")
            if co_s:
                nom.setdefault(co_s, "")
                cods.setdefault(co_s, [])
    return c2u, nom, cods


def inspeccionar_sqlite(db_path: str) -> Dict[str, Any]:
    """Inspecciona un archivo dian.db en modo solo lectura para el asistente web de migración."""
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    try:
        ts = _sqlite_tables(con)
        c2u, nom, _ = _unidades_sqlite(con, ts)
        total = 0
        for t in ("di_aux", "di_dian", "di_erp", "di_prov", "di_res_fact", "di_res_mov", "di_gestion", "di_manual", "di_usu_manual"):
            if t in ts:
                total += int(con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] or 0)
        tiene_res = False
        for t in ("di_res_fact", "di_res_mov"):
            if t in ts and int(con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] or 0) > 0:
                tiene_res = True
                break
        unidades = sorted(set(c2u.values()) | set(nom.keys()))
        return {
            "total_filas": total,
            "tiene_resultados": tiene_res,
            "companias": [{"compania": u, "nombre": nom.get(u, "")} for u in unidades],
        }
    finally:
        con.close()


def analizar_migracion(
    db_path: str,
    companias: Optional[List[str]] = None,
    incluir_catalogos: bool = True,
    modo_resultados: str = "migrar_db",
    politica_existentes: str = "reemplazar",
) -> Dict[str, Any]:
    """Dry-run sin escritura sobre dian.db: calcula conteos por compañía y costo estimado en Catalyst Lakehouse."""
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    try:
        ts = _sqlite_tables(con)
        c2u, nom, cods = _unidades_sqlite(con, ts)
        sel = list(dict.fromkeys(str(c) for c in (companias or []) if str(c).strip()))
        if not sel:
            sel = sorted(set(c2u.values()) | set(nom.keys()))
        runs_ex = set(cat.listar_runs().keys())

        def _cnt(tbl: str, where: str = "", params=()) -> int:
            if tbl not in ts:
                return 0
            q = f"SELECT COUNT(*) FROM {tbl}" + (f" WHERE {where}" if where else "")
            return int(con.execute(q, params).fetchone()[0] or 0)

        cat_filas = 0
        if incluir_catalogos:
            for t in ("di_reglas", "di_companias", "di_usuarios", "di_puc", "di_conceptos", "di_fiscal", "di_fiscal_aj"):
                cat_filas += _cnt(t)
        prov_filas = _cnt("di_prov")
        um_filas = _cnt("di_usu_manual")

        por_comp = []
        tot_escribir = cat_filas + prov_filas + um_filas
        for u in sel:
            cs = list(dict.fromkeys((cods.get(u) or []) + [u]))
            ph = ",".join("?" * len(cs))
            n_d = _cnt("di_dian", "compania=?", (u,))
            n_a = _cnt("di_aux", f"compania IN ({ph})", cs)
            n_e = _cnt("di_erp", f"compania IN ({ph})", cs)
            n_gf = _cnt("di_gestion", "compania=? AND tipo='factura'", (u,))
            n_gm = _cnt("di_gestion", "compania=? AND tipo='mov'", (u,))
            n_m = _cnt("di_manual", "compania=?", (u,))
            n_rf = _cnt("di_res_fact", "compania=?", (u,)) if modo_resultados == "migrar_db" else 0
            n_rm = _cnt("di_res_mov", "compania=?", (u,)) if modo_resultados == "migrar_db" else 0
            f_comp = n_d + n_a + n_e + n_gf + n_gm + n_m + n_rf + n_rm
            tot_escribir += f_comp
            por_comp.append({
                "compania": u, "nombre": nom.get(u, ""),
                "dian": n_d, "dian_a_escribir": n_d,
                "aux": n_a, "aux_a_escribir": n_a,
                "erp": n_e, "gestion_factura": n_gf, "gestion_mov": n_gm,
                "manual": n_m, "res_fact": n_rf, "res_mov": n_rm,
                "conciliada_en_catalyst": u in runs_ex,
                "filas_a_escribir": f_comp,
            })

        # Costo real en Lakehouse: solo escrituras de catálogos/manifiesto en Data Store (~$0.0001/row) + ~15-40 PUTs Stratus (~$0.0002)
        ds_writes = cat_filas + um_filas + sum(x["manual"] for x in por_comp) + len(sel) * 3 + 30
        costo_usd = round(ds_writes * 0.0001 + 0.001, 4)
        return {
            "ok": True,
            "alcance_migracion": "reemplazo_completo",
            "nota_alcance": (
                "La migración Lakehouse ejecuta un reemplazo completo del módulo con el archivo dian.db "
                "(ideal para inicialización o corte limpio). Las compañías seleccionadas aplican a esta vista y al cuadre posterior."
            ),
            "companias": sel,
            "incluir_catalogos": incluir_catalogos,
            "modo_resultados": modo_resultados,
            "politica_existentes": "reemplazar",
            "total_filas_a_escribir": tot_escribir,
            "total_filas_omitidas": 0,
            "costo_estimado_usd": costo_usd,
            "por_compania": por_comp,
            "catalogos_filas": cat_filas,
            "prov_filas": prov_filas,
            "usu_manual_filas": um_filas,
        }
    finally:
        con.close()


def cuadrar_por_compania(db_path: str, companias: Optional[List[str]] = None) -> Dict[str, Any]:
    """Cuadre detallado por compañía entre dian.db (SQLite) y Catalyst Lakehouse para la UI dmHtmlCuadre."""
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    try:
        ts = _sqlite_tables(con)
        c2u, nom, cods = _unidades_sqlite(con, ts)
        sel = list(dict.fromkeys(str(c) for c in (companias or []) if str(c).strip()))
        if not sel:
            sel = sorted(set(c2u.values()) | set(nom.keys()))

        lh_dian = {
            str(r[0]): int(r[1] or 0)
            for r in LH.query_tuples("SELECT compania, COUNT(*) FROM di_dian GROUP BY compania", tablas=["di_dian"])
        }
        lh_aux_by_cod = {
            str(r[0]): (int(r[1] or 0), float(r[2] or 0.0))
            for r in LH.query_tuples(
                "SELECT compania, COUNT(*), SUM(ABS(COALESCE(credito,0))-ABS(COALESCE(debito,0))) FROM di_aux GROUP BY compania",
                tablas=["di_aux"],
            )
        }

        filas = []
        ok_all = True
        for u in sel:
            cs = list(dict.fromkeys((cods.get(u) or []) + [u]))
            ph = ",".join("?" * len(cs))
            d_sq = int(con.execute("SELECT COUNT(*) FROM di_dian WHERE compania=?", (u,)).fetchone()[0] or 0) if "di_dian" in ts else 0
            if "di_aux" in ts:
                row_a = con.execute(
                    f"SELECT COUNT(*), SUM(ABS(COALESCE(credito,0))-ABS(COALESCE(debito,0))) FROM di_aux WHERE compania IN ({ph})",
                    cs,
                ).fetchone()
                a_sq, ing_sq = int(row_a[0] or 0), round(float(row_a[1] or 0.0), 2)
            else:
                a_sq, ing_sq = 0, 0.0
            d_lh = lh_dian.get(u, 0)
            a_lh = sum(lh_aux_by_cod.get(c_, (0, 0.0))[0] for c_ in cs)
            ing_lh = round(sum(lh_aux_by_cod.get(c_, (0, 0.0))[1] for c_ in cs), 2)
            ok_c = (d_sq == d_lh) and (a_sq == a_lh) and (abs(ing_sq - ing_lh) < 0.05)
            if not ok_c:
                ok_all = False
            filas.append({
                "compania": u,
                "ok": ok_c,
                "dian_sqlite_n": d_sq,
                "dian_catalyst_n": d_lh,
                "aux_sqlite_n": a_sq,
                "aux_catalyst_n": a_lh,
                "aux_sqlite_ing": ing_sq,
                "aux_catalyst_ing": ing_lh,
            })
        return {"ok": ok_all, "filas": filas}
    finally:
        con.close()


def migrar_desde_sqlite(
    db_path: str,
    incluir_catalogos: bool = True,
    usuario: str = "migrador",
    progress_cb=None,
    modo_resultados: str = "migrar_db",
) -> Dict[str, Any]:
    """Reemplaza por completo el estado del Lakehouse desde `dian.db` (Parquet ZSTD en Stratus + tablas ligeras en Data Store)."""
    t0 = time.perf_counter()
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    ts = _sqlite_tables(con)
    stats: Dict[str, Any] = {"alcance_migracion": "reemplazo_completo", "parquet": {}, "datastore": {}, "elapsed_ms": 0}

    def _prog(pct: int, msg: str):
        if progress_cb:
            try:
                progress_cb(pct, msg)
            except Exception:
                pass

    try:
        # 1. Catálogos ligeros en Data Store
        if incluir_catalogos:
            _prog(10, "Migrando catálogos ligeros a Data Store…")
            if "di_reglas" in ts:
                ex = {str(r.get("clave") or ""): str(r.get("ROWID") or "") for r in cc.zcql_fetch_all("di_reglas", "ROWID, clave")}
                rows_r = [dict(r) for r in con.execute("SELECT clave, valor FROM di_reglas")]
                for r in rows_r:
                    k, v = str(r["clave"]), str(r["valor"])
                    if k in ex and ex[k]:
                        cc.update_row("di_reglas", {"ROWID": ex[k], "clave": k, "valor": v})
                    else:
                        cc.insert_row("di_reglas", {"clave": k, "valor": v})
                stats["datastore"]["di_reglas"] = len(rows_r)

            if "di_companias" in ts:
                rows_c = [
                    {
                        "compania": str(r["compania"]), "nombre": str(r["nombre"] or ""), "nit": str(r["nit"] or ""),
                        "factor": float(r["factor"] if r["factor"] not in (None, "") else 1.0),
                        "docs_factor": str(r["docs_factor"] or ""),
                        "nombre_matriz": str(r["nombre_matriz"] or "") if "nombre_matriz" in r.keys() else "",
                        "actualizado_por": str(r["actualizado_por"] or usuario),
                        "actualizado_en": str(r["actualizado_en"] or dom.ahora()),
                    }
                    for r in con.execute("SELECT * FROM di_companias")
                ]
                if rows_c:
                    cat._sync_catalog("di_companias", "compania", rows_c)
                stats["datastore"]["di_companias"] = len(rows_c)

            if "di_usuarios" in ts:
                rows_u = [
                    {
                        "usuario": dom.ukey(r["usuario"]), "nombre": str(r["nombre"] or ""),
                        "area": str(r["area"] or "").strip().upper(),
                        "actualizado_por": str(r["actualizado_por"] or usuario),
                        "actualizado_en": str(r["actualizado_en"] or dom.ahora()),
                    }
                    for r in con.execute("SELECT * FROM di_usuarios") if r["usuario"]
                ]
                if rows_u:
                    cat._sync_catalog("di_usuarios", "usuario", rows_u)
                stats["datastore"]["di_usuarios"] = len(rows_u)

            if "di_puc" in ts:
                rows_p = [
                    {
                        "codigo": str(r["codigo"]), "nombre": str(r["nombre"] or ""),
                        "nivel": str(r["nivel"] or ""),
                        "actualizado_por": str(r["actualizado_por"] or usuario),
                        "actualizado_en": str(r["actualizado_en"] or dom.ahora()),
                    }
                    for r in con.execute("SELECT * FROM di_puc") if r["codigo"]
                ]
                if rows_p:
                    cat._sync_catalog("di_puc", "codigo", rows_p)
                stats["datastore"]["di_puc"] = len(rows_p)

            if "di_conceptos" in ts:
                rows_cn = [
                    {
                        "concepto": str(r["concepto"]), "descripcion": str(r["descripcion"] or ""),
                        "orden": int(r["orden"] or 0),
                        "actualizado_por": str(r["actualizado_por"] or usuario),
                        "actualizado_en": str(r["actualizado_en"] or dom.ahora()),
                    }
                    for r in con.execute("SELECT * FROM di_conceptos") if r["concepto"]
                ]
                if rows_cn:
                    cat._sync_catalog("di_conceptos", "concepto", rows_cn)
                stats["datastore"]["di_conceptos"] = len(rows_cn)

            if "di_fiscal" in ts:
                rows_f = []
                for r in con.execute("SELECT * FROM di_fiscal"):
                    p_, co_ = str(r["prefijo"] or ""), str(r["compania"] or "")
                    dep_ = int(r["depurar"]) if "depurar" in r.keys() and r["depurar"] is not None else 1
                    rows_f.append({
                        "key_fiscal": f"{p_}|{co_}", "prefijo": p_, "compania": co_,
                        "descripcion": str(r["descripcion"] or ""), "pct_ajuste": float(r["pct_ajuste"] or 0),
                        "no_facturable": str(r["no_facturable"] or ""), "depurar": dep_,
                        "actualizado_por": str(r["actualizado_por"] or usuario),
                        "actualizado_en": str(r["actualizado_en"] or dom.ahora()),
                    })
                if rows_f:
                    cat._sync_catalog("di_fiscal", "key_fiscal", rows_f)
                stats["datastore"]["di_fiscal"] = len(rows_f)

            if "di_fiscal_aj" in ts:
                rows_aj = [
                    {
                        "key_aj": f"{r['unidad']}|{r['periodo']}|{r['compania']}|{r['cuenta']}",
                        "unidad": str(r["unidad"] or ""), "periodo": str(r["periodo"] or ""),
                        "compania": str(r["compania"] or ""), "cuenta": str(r["cuenta"] or ""),
                        "aumento": float(r["aumento"] or 0), "ajuste": float(r["ajuste"] or 0),
                        "observacion": str(r["observacion"] or ""), "usuario": str(r["usuario"] or ""),
                        "fecha": str(r["fecha"] or ""),
                    }
                    for r in con.execute("SELECT * FROM di_fiscal_aj")
                ]
                if rows_aj:
                    cat._sync_catalog("di_fiscal_aj", "key_aj", rows_aj)
                stats["datastore"]["di_fiscal_aj"] = len(rows_aj)

        # 2. Tablas interactivas ligeras: lh_manual, lh_usu_manual, di_cargas, di_runs
        _prog(25, "Migrando cargas, corridas y cruces manuales a Data Store…")
        if "di_manual" in ts:
            rows_m = [
                {
                    "aux_id": int(r["aux_id"]), "compania": str(r["compania"] or ""), "factura": str(r["factura"] or ""),
                    "usuario": str(r["usuario"] or ""), "creado_en": str(r["creado_en"] or ""),
                    "observacion": str(r["observacion"] or ""),
                    "factor": float(r["factor"] or 0.0) if "factor" in r.keys() and r["factor"] is not None else 0.0,
                }
                for r in con.execute("SELECT * FROM di_manual")
            ]
            cat._sync_catalog("lh_manual", "aux_id", rows_m)
            stats["datastore"]["lh_manual"] = len(rows_m)

        if "di_usu_manual" in ts:
            rows_um = [
                {
                    "aux_id": int(r["aux_id"]), "usuario": dom.ukey(r["usuario"]),
                    "asignado_por": str(r["asignado_por"] or ""), "asignado_en": str(r["asignado_en"] or ""),
                }
                for r in con.execute("SELECT * FROM di_usu_manual")
            ]
            cat._sync_catalog("lh_usu_manual", "aux_id", rows_um)
            stats["datastore"]["lh_usu_manual"] = len(rows_um)

        old_to_new_cid: Dict[int, str] = {}
        if "di_cargas" in ts:
            ex_cargas = cc.zcql_fetch_all("di_cargas", "ROWID")
            if ex_cargas:
                cc.delete_by_rowids("di_cargas", [r["ROWID"] for r in ex_cargas if r.get("ROWID")])
            n_c = 0
            for r in con.execute("SELECT * FROM di_cargas ORDER BY id"):
                d = dict(r)
                ins = cc.insert_row(
                    "di_cargas",
                    {
                        "tipo": str(d.get("tipo") or ""), "archivo": str(d.get("archivo") or "")[:500],
                        "usuario": str(d.get("usuario") or ""), "cargado_en": str(d.get("cargado_en") or ""),
                        "n": int(d.get("n") or 0), "companias": str(d.get("companias") or "[]")[:9000],
                        "meses": str(d.get("meses") or "[]")[:9000], "avisos": str(d.get("avisos") or "{}")[:9000],
                        "estado": str(d.get("estado") or "Publicada"), "stage_key": "", "stratus_keys": "[]",
                        "eliminado_por": str(d.get("eliminado_por") or ""), "eliminado_en": str(d.get("eliminado_en") or ""),
                        "publicado_por": str(d.get("publicado_por") or ""), "publicado_en": str(d.get("publicado_en") or ""),
                    },
                )
                old_to_new_cid[int(d["id"])] = str(ins.get("ROWID") or d["id"])
                n_c += 1
            stats["datastore"]["di_cargas"] = n_c

        if "di_runs" in ts:
            ex_runs = cc.zcql_fetch_all("di_runs", "ROWID")
            if ex_runs:
                cc.delete_by_rowids("di_runs", [r["ROWID"] for r in ex_runs if r.get("ROWID")])
            if modo_resultados == "migrar_db":
                rows_run = [
                    {
                        "run_id": f"mig_{r['compania']}", "compania": str(r["compania"]),
                        "usuario": str(r["usuario"] or ""), "ejecutado_en": str(r["ejecutado_en"] or ""),
                        "resumen": str(r["resumen"] or "{}"), "estado": "ACTIVO",
                    }
                    for r in con.execute("SELECT * FROM di_runs")
                ]
                if rows_run:
                    cc.insert_rows("di_runs", rows_run)
                stats["datastore"]["di_runs"] = len(rows_run)
            else:
                stats["datastore"]["di_runs"] = 0

        def _cid(v):
            if v is None:
                return ""
            try:
                return old_to_new_cid.get(int(v), str(v))
            except Exception:
                return str(v)

        # 3. Tablas pesadas → Parquet ZSTD particionado en Stratus
        LH.refresh_manifest(force=True)
        obsoletas_eliminadas = 0

        def _limpiar_particiones_obsoletas(tabla: str, vigentes: set) -> int:
            """Elimina de ws_manifest las particiones previas de `tabla` que ya no existen en el nuevo .db."""
            with LH._lock:
                items = list(LH._state["entries"].items())
            rids_del: List[str] = []
            kps_del: List[str] = []
            for kp, e in items:
                if e.get("tabla") == tabla and str(e.get("particion") or "") not in vigentes:
                    kps_del.append(kp)
                    if e.get("ROWID"):
                        rids_del.append(str(e["ROWID"]))
            if rids_del:
                cc.delete_by_rowids("ws_manifest", rids_del)
            if kps_del:
                with LH._lock:
                    for kp in kps_del:
                        LH._state["entries"].pop(kp, None)
            return len(kps_del)

        if "di_aux" in ts:
            _prog(40, "Exportando di_aux a Parquet particionado por mes…")
            grupos: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
            max_id = 0
            for r in con.execute("SELECT * FROM di_aux ORDER BY id"):
                d = dict(r)
                d["carga_id"] = _cid(d.get("carga_id"))
                max_id = max(max_id, int(d["id"]))
                pk = str(d.get("mes") or (d.get("fecha") or "")[:7] or "sin_mes")
                grupos[pk].append(d)
            for pk, rows in grupos.items():
                LH.write_partition("di_aux", pk, rows, bump=False)
            obsoletas_eliminadas += _limpiar_particiones_obsoletas("di_aux", set(grupos.keys()))
            LH.set_sequence_floor("di_aux_id", max_id)
            stats["parquet"]["di_aux"] = {"filas": sum(len(v) for v in grupos.values()), "particiones": len(grupos)}

        if "di_dian" in ts:
            _prog(55, "Exportando di_dian a Parquet particionado (compania)…")
            grupos = defaultdict(list)
            max_id = 0
            for r in con.execute("SELECT * FROM di_dian ORDER BY id"):
                d = dict(r)
                d["carga_id"] = _cid(d.get("carga_id"))
                max_id = max(max_id, int(d["id"]))
                grupos[str(d["compania"])].append(d)
            for pk, rows in grupos.items():
                LH.write_partition("di_dian", pk, rows, bump=False)
            obsoletas_eliminadas += _limpiar_particiones_obsoletas("di_dian", set(grupos.keys()))
            LH.set_sequence_floor("di_dian_id", max_id)
            stats["parquet"]["di_dian"] = {"filas": sum(len(v) for v in grupos.values()), "particiones": len(grupos)}

        if "di_erp" in ts:
            _prog(65, "Exportando di_erp a Parquet…")
            rows_erp = []
            max_id = 0
            for r in con.execute("SELECT * FROM di_erp ORDER BY id"):
                d = dict(r)
                d["carga_id"] = _cid(d.get("carga_id"))
                max_id = max(max_id, int(d["id"]))
                rows_erp.append(d)
            if rows_erp:
                LH.write_partition("di_erp", "all", rows_erp, bump=False)
            obsoletas_eliminadas += _limpiar_particiones_obsoletas("di_erp", {"all"} if rows_erp else set())
            LH.set_sequence_floor("di_erp_id", max_id)
            stats["parquet"]["di_erp"] = {"filas": len(rows_erp), "particiones": 1 if rows_erp else 0}

        if "di_prov" in ts:
            _prog(72, "Exportando di_prov a Parquet…")
            rows_pv = []
            for r in con.execute("SELECT * FROM di_prov"):
                d = dict(r)
                d["carga_id"] = _cid(d.get("carga_id"))
                rows_pv.append(d)
            if rows_pv:
                LH.write_partition("di_prov", "all", rows_pv, bump=False)
            obsoletas_eliminadas += _limpiar_particiones_obsoletas("di_prov", {"all"} if rows_pv else set())
            stats["parquet"]["di_prov"] = {"filas": len(rows_pv), "particiones": 1 if rows_pv else 0}

        if modo_resultados == "migrar_db":
            if "di_res_fact" in ts:
                _prog(80, "Exportando di_res_fact a Parquet particionado (compania)…")
                grupos = defaultdict(list)
                for r in con.execute("SELECT * FROM di_res_fact"):
                    d = dict(r)
                    d["area"] = str(d.get("area") or "").upper()
                    grupos[str(d["compania"])].append(d)
                for pk, rows in grupos.items():
                    LH.write_partition("di_res_fact", pk, rows, bump=False)
                obsoletas_eliminadas += _limpiar_particiones_obsoletas("di_res_fact", set(grupos.keys()))
                stats["parquet"]["di_res_fact"] = {"filas": sum(len(v) for v in grupos.values()), "particiones": len(grupos)}

            if "di_res_mov" in ts:
                _prog(88, "Exportando di_res_mov a Parquet en buckets deterministas…")
                grupos = defaultdict(list)
                for r in con.execute("SELECT * FROM di_res_mov"):
                    d = dict(r)
                    d["area"] = str(d.get("area") or "").upper()
                    grupos[res_mov_bucket(str(d["compania"]))].append(d)
                for pk, rows in grupos.items():
                    LH.write_partition("di_res_mov", pk, rows, bump=False)
                obsoletas_eliminadas += _limpiar_particiones_obsoletas("di_res_mov", set(grupos.keys()))
                stats["parquet"]["di_res_mov"] = {"filas": sum(len(v) for v in grupos.values()), "particiones": len(grupos)}
        else:
            obsoletas_eliminadas += _limpiar_particiones_obsoletas("di_res_fact", set())
            obsoletas_eliminadas += _limpiar_particiones_obsoletas("di_res_mov", set())

        if "di_gestion" in ts:
            _prog(94, "Exportando histórico di_gestion (12k+ filas) a di_gestion_base.parquet…")
            rows_g = []
            for r in con.execute("SELECT * FROM di_gestion ORDER BY id"):
                d = dict(r)
                rows_g.append({
                    "id": int(d["id"]), "compania": str(d.get("compania") or ""), "tipo": str(d.get("tipo") or ""),
                    "clave": str(d.get("clave") or ""), "area": str(d.get("area") or ""), "texto": str(d.get("texto") or ""),
                    "usuario": str(d.get("usuario") or ""), "creado_en": str(d.get("creado_en") or ""),
                    "causal": str(d.get("causal") or ""), "concepto": str(d.get("concepto") or ""),
                })
            if rows_g:
                LH.write_partition("di_gestion_base", "all", rows_g, bump=False)
            obsoletas_eliminadas += _limpiar_particiones_obsoletas("di_gestion_base", {"all"} if rows_g else set())
            # Limpiar delta viejo en Data Store para evitar duplicados
            ex_g = cc.zcql_fetch_all("di_gestion", "ROWID")
            if ex_g:
                cc.delete_by_rowids("di_gestion", [r["ROWID"] for r in ex_g if r.get("ROWID")])
            stats["parquet"]["di_gestion_base"] = {"filas": len(rows_g), "particiones": 1 if rows_g else 0}

        stats["particiones_obsoletas_limpiadas"] = obsoletas_eliminadas

        LH.bump_version()
        cat._bump_ds()
        gest.invalidar_gestion()
        stats["elapsed_ms"] = round((time.perf_counter() - t0) * 1000.0, 1)
        stats["lakehouse"] = LH.stats()
        _prog(100, "Migración Lakehouse completada")
        return {"ok": True, **stats}
    finally:
        con.close()


def cuadrar_contra_sqlite(db_path: str) -> Dict[str, Any]:
    """Cuadra conteos y sumas clave entre dian.db (SQLite) y Lakehouse (Parquet + DuckDB)."""
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        comp = {}
        for t in ("di_aux", "di_dian", "di_erp", "di_prov", "di_res_fact", "di_res_mov"):
            n_sq = int(con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0])
            n_lh = int(LH.query_tuples(f"SELECT COUNT(*) FROM {t}", tablas=[t])[0][0])
            comp[t] = {"sqlite": n_sq, "lakehouse": n_lh, "ok": n_sq == n_lh}
        s_aux_sq = round(float(con.execute("SELECT SUM(ABS(COALESCE(credito,0))-ABS(COALESCE(debito,0))) FROM di_aux").fetchone()[0] or 0), 2)
        s_aux_lh = round(float(LH.query_tuples("SELECT SUM(ABS(COALESCE(credito,0))-ABS(COALESCE(debito,0))) FROM di_aux", tablas=["di_aux"])[0][0] or 0), 2)
        s_dian_sq = round(float(con.execute("SELECT SUM(valor) FROM di_dian").fetchone()[0] or 0), 2)
        s_dian_lh = round(float(LH.query_tuples("SELECT SUM(valor) FROM di_dian", tablas=["di_dian"])[0][0] or 0), 2)
        ok_all = all(v["ok"] for v in comp.values()) and abs(s_aux_sq - s_aux_lh) < 0.01 and abs(s_dian_sq - s_dian_lh) < 0.01
        return {
            "ok": ok_all,
            "conteos": comp,
            "sumas": {
                "di_aux_ingreso": {"sqlite": s_aux_sq, "lakehouse": s_aux_lh, "diff": round(s_aux_lh - s_aux_sq, 2)},
                "di_dian_valor": {"sqlite": s_dian_sq, "lakehouse": s_dian_lh, "diff": round(s_dian_lh - s_dian_sq, 2)},
            },
        }
    finally:
        con.close()
