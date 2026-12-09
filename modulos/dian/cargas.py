"""Importación, staging en Stratus, publicación en Parquet particionado y consulta de cargas."""
import gc
import io
import json
import os
import re
import threading
import time
import uuid
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple

from core import catalyst_client as cc
from core import locks_jobs as lj
from modulos.dian import catalogos as cat
from modulos.dian import dominio as dom
from modulos.dian import lectura as _dd
from modulos.dian.schema import LH, res_mov_bucket

COLS = {
    "dian": [
        ("compania", "Compañía"), ("factura", "Factura"), ("tipo_doc", "Tipo de documento"),
        ("fecha", "Fecha emisión"), ("nit", "NIT receptor"), ("receptor", "Receptor"),
        ("iva", "IVA"), ("total", "Total"), ("valor", "Valor DIAN"), ("estado", "Estado"),
    ],
    "prov": [
        ("factura", "Factura"), ("tipo_doc", "Tipo"), ("fecha", "Fecha"), ("nit", "Identificación"),
        ("nombre", "Nombre"), ("total", "Total factura"), ("base", "Base imponible"),
        ("descripcion_dian", "Descripción DIAN"), ("estado_factura", "Estado factura"), ("rechazos", "Rechazos"),
    ],
    "erp": [
        ("compania", "Compañía"), ("factura", "Factura"), ("batch", "Batch"), ("fecha", "Fecha"),
        ("an8", "AN8"), ("cliente", "Cliente"), ("hc", "HC"), ("iva", "IVA"),
        ("total", "Total"), ("tipo_doc", "Tipo doc"), ("usuario", "Usuario"),
    ],
    "aux": [
        ("compania", "Compañía"), ("fecha", "Fecha"), ("libro", "Libro"), ("cuenta_contable", "Cuenta"),
        ("descripcion_cuenta", "Nombre de la cuenta"), ("tipo_documento", "Tipo doc"), ("documento", "Documento"),
        ("batch", "Batch"), ("an8", "AN8"), ("descripcion_an8", "Tercero"), ("proyecto", "Proyecto"),
        ("debito", "Débito"), ("credito", "Crédito"), ("usuario", "Usuario"),
    ],
}
NUM_COLS = {"iva", "total", "valor", "base", "debito", "credito", "rechazos"}

_STAGE_LOCK = threading.Lock()
_STAGE_CACHE: Dict[str, List[Dict[str, Any]]] = {}


def _req(T, nombre_tipo: str, claves: List[str]):
    if T is None:
        raise ValueError(f"No es un {nombre_tipo}: faltan columnas ({', '.join(claves)})")
    return T


def _imp_dian_con_mapa(archivo, nombre: str, CO: Dict[str, str]):
    idx, rows = _req(dom.iter_tabla_idx(archivo, nombre, ["FOLIO", "PREFIJO", "NITEMISOR", "TOTAL"]), "Informe DIAN", ["Folio", "Prefijo", "NIT Emisor", "Total"])
    out, av = [], {"recibidos": 0, "sin_compania": 0, "nits_sin_compania": []}
    nits_sin = set()
    g = dom.col_val
    for r in rows:
        if "RECIB" in dom._cab(g(r, idx, "GRUPO")):
            av["recibidos"] += 1
            continue
        ne = dom.nit(g(r, idx, "NITEMISOR"))
        co = CO.get(ne) or CO.get(dom.canon_nit(ne))
        if not co:
            av["sin_compania"] += 1
            nits_sin.add(ne)
            continue
        fa = dom.factura(g(r, idx, "PREFIJO"), g(r, idx, "FOLIO"))
        if not fa:
            continue
        tot = dom.num(g(r, idx, "TOTAL"))
        iva = dom.num(g(r, idx, "IVA"))
        out.append({
            "compania": co, "factura": fa, "tipo_doc": dom._txt(g(r, idx, "TIPODEDOCUMENTO")),
            "cufe": dom._txt(g(r, idx, "CUFECUDE")), "prefijo": dom._txt(g(r, idx, "PREFIJO")),
            "folio": dom._txt(g(r, idx, "FOLIO")), "fecha": dom.fs(g(r, idx, "FECHAEMISION")),
            "nit": dom.nit(g(r, idx, "NITRECEPTOR")), "receptor": dom._txt(g(r, idx, "NOMBRERECEPTOR")),
            "iva": iva, "total": tot, "valor": tot - iva,
            "estado": dom._txt(g(r, idx, "ESTADO")), "grupo": dom._txt(g(r, idx, "GRUPO")),
        })
    av["nits_sin_compania"] = sorted(nits_sin)
    if av["sin_compania"] and not out:
        raise ValueError(f"El NIT emisor {', '.join(av['nits_sin_compania'][:5])} no está en Control › Parámetros › Base de compañías")
    if av["recibidos"] and not out:
        raise ValueError("El archivo solo trae documentos del grupo «Recibido»; importe el reporte de documentos EMITIDOS")
    return out, av


def _imp_prov(archivo, nombre: str):
    idx, rows = _req(dom.iter_tabla_idx(archivo, nombre, ["PREFIJO", "CONSECUTIVO", "TOTALFACTURA"]), "Informe Proveedor", ["PREFIJO", "CONSECUTIVO", "TOTAL_FACTURA"])
    out, g = [], dom.col_val
    for r in rows:
        fa = dom.factura(g(r, idx, "PREFIJO"), g(r, idx, "CONSECUTIVO"))
        if not fa:
            continue
        out.append({
            "factura": fa, "prefijo": dom._txt(g(r, idx, "PREFIJO")), "consecutivo": dom._txt(g(r, idx, "CONSECUTIVO")),
            "tipo_doc": dom._txt(g(r, idx, "TIPODOCUMENTO")), "cufe": dom._txt(g(r, idx, "CUFE")),
            "nit": dom.nit(g(r, idx, "NUMEROIDENTIFICACION")), "nombre": dom._txt(g(r, idx, "NOMBRECOMPLETO")),
            "total": dom.num(g(r, idx, "TOTALFACTURA")), "base": dom.num(g(r, idx, "TOTALBASEIMPONIBLE")),
            "fecha": dom.fs(g(r, idx, "FECHAFACTURACION") or g(r, idx, "FECHAFACTURACIONDDMMYYYY")),
            "estado_dian": dom._txt(g(r, idx, "ESTADODIAN")), "descripcion_dian": dom._txt(g(r, idx, "DESCRIPCIONDIAN")),
            "estado_factura": dom._txt(g(r, idx, "ESTADOFACTURA")), "rechazos": int(dom.num(g(r, idx, "CANTIDADDEVECESRECHAZADA"))),
        })
    return out, {}


def _imp_erp(archivo, nombre: str):
    idx, rows = _req(dom.iter_tabla_idx(archivo, nombre, ["CODCIA", "PREFIJO", "CONSECUTIVO", "BATCH"]), "Informe de facturas ERP", ["Cod. Cia", "Prefijo", "Consecutivo", "Batch"])
    out, g = [], dom.col_val
    for r in rows:
        fa = dom.factura(g(r, idx, "PREFIJO"), g(r, idx, "CONSECUTIVO"))
        if not fa:
            continue
        out.append({
            "compania": dom.cia(g(r, idx, "CODCIA")), "factura": fa, "prefijo": dom._txt(g(r, idx, "PREFIJO")),
            "consecutivo": dom._txt(g(r, idx, "CONSECUTIVO")), "batch": _dd._id(g(r, idx, "BATCH")),
            "an8": _dd._id(g(r, idx, "AN8")), "cliente": dom._txt(g(r, idx, "NOMBRECLIENTE")),
            "hc": _dd._id(g(r, idx, "HC")), "proyecto": dom._txt(g(r, idx, "PROYECTO")),
            "fecha": dom.fs(g(r, idx, "FECFACT")), "iva": dom.num(g(r, idx, "IVA")),
            "total": dom.num(g(r, idx, "VRTOTAL")), "tipo_doc": dom._txt(g(r, idx, "TIPODOC")),
            "estado_fe": dom._txt(g(r, idx, "ESTADOFE")), "usuario": dom._txt(g(r, idx, "USUARIO")).upper(),
        })
    return out, {}


def _imp_aux_con_reglas(archivo, nombre: str, R: Dict[str, Any]):
    idx, rows = _req(
        dom.iter_tabla_idx(archivo, nombre, ["COMPANIA", "AN8", "FECHA", "BATCH", "CUENTACONTABLE", "DEBITO", "CREDITO"]),
        "Auxiliar contable",
        ["COMPANIA", "AN8", "FECHA", "BATCH", "CUENTA_CONTABLE", "DEBITO", "CREDITO"],
    )
    P = R["cuentas"].split()
    cu_u = dom._cab(R["campo_usuario"])
    out, av = [], {"fuera_de_cuentas": 0, "sin_fecha": 0}
    g = dom.col_val
    for r in rows:
        cu = dom._txt(g(r, idx, "CUENTACONTABLE"))
        if not dom.cuenta_de_ingreso(cu, P):
            av["fuera_de_cuentas"] += 1
            continue
        f = dom.fs(g(r, idx, "FECHA"))
        if not f:
            av["sin_fecha"] += 1
            continue
        u_pair = {"USUARIOCREACION": g(r, idx, "USUARIOCREACION"), "USUARIOTRANSACCION": g(r, idx, "USUARIOTRANSACCION")}
        out.append({
            "compania": dom.cia(g(r, idx, "COMPANIA")), "sucursal": dom._txt(g(r, idx, "SUCURSAL")),
            "ciudad": dom._txt(g(r, idx, "CIUDAD")), "codigo_cuenta": dom._txt(g(r, idx, "CODIGOCUENTA")),
            "an8": _dd._id(g(r, idx, "AN8")), "descripcion_an8": dom._txt(g(r, idx, "DESCRIPCIONAN8")),
            "fecha": f, "libro": dom._txt(g(r, idx, "LIBRO")),
            "descripcion_cuenta": dom._txt(g(r, idx, "DESCRIPCIONCUENTA")), "documento": _dd._id(g(r, idx, "DOCUMENTO")),
            "tipo_documento": dom._txt(g(r, idx, "TIPODOCUMENTO")).upper(), "proyecto": _dd._id(g(r, idx, "PROYECTO")),
            "descripcion_proyecto": dom._txt(g(r, idx, "DESCRIPCIONPROYECTO")), "batch": _dd._id(g(r, idx, "BATCH")),
            "descripcion_batch": dom._txt(g(r, idx, "DESCRIPCIONBATCH")), "cuenta_contable": cu,
            "inicial": dom.num(g(r, idx, "INICIAL")), "debito": dom.num(g(r, idx, "DEBITO")),
            "credito": dom.num(g(r, idx, "CREDITO")), "usuario": dom.usuario_mov(u_pair, cu_u), "mes": f[:7],
        })
    if not out:
        raise ValueError(f"El auxiliar no trae movimientos de las cuentas de ingreso ({R['cuentas']}); revise Control › Reglas")
    return out, av


def _norm_carga(r: Dict[str, Any]) -> Dict[str, Any]:
    def _j(v, d):
        try:
            return json.loads(v) if isinstance(v, str) and v else (v if isinstance(v, type(d)) else d)
        except Exception:
            return d
    return {
        "id": str(r.get("ROWID") or r.get("id") or ""),
        "tipo": str(r.get("tipo") or ""),
        "archivo": str(r.get("archivo") or ""),
        "usuario": str(r.get("usuario") or ""),
        "cargado_en": str(r.get("cargado_en") or ""),
        "n": int(float(r.get("n") or 0)),
        "companias": _j(r.get("companias"), []),
        "meses": _j(r.get("meses"), []),
        "avisos": _j(r.get("avisos"), {}),
        "estado": str(r.get("estado") or ""),
        "stage_key": str(r.get("stage_key") or ""),
        "stratus_keys": _j(r.get("stratus_keys"), []),
        "eliminado_por": str(r.get("eliminado_por") or ""),
        "eliminado_en": str(r.get("eliminado_en") or ""),
        "publicado_por": str(r.get("publicado_por") or ""),
        "publicado_en": str(r.get("publicado_en") or ""),
    }


def detalle_carga(cid: Any) -> Dict[str, Any]:
    cid_s = str(cid).strip()
    rows = cc.zcql_query(f"SELECT * FROM di_cargas WHERE ROWID={int(cid_s)} LIMIT 1", primary_table="di_cargas")
    if not rows:
        raise ValueError("La carga no existe")
    return _norm_carga(rows[0])


def cargas(tipo: str) -> Dict[str, Any]:
    cat.iniciar()
    rows = cc.zcql_fetch_all("di_cargas", "*", where=f"tipo={cc.zcql_escape(tipo)}", order_by="ROWID DESC")
    L = [_norm_carga(r) for r in rows[:300]]
    tbl = {"dian": "di_dian", "prov": "di_prov", "erp": "di_erp", "aux": "di_aux"}[tipo]
    n = LH.query_tuples(f"SELECT COUNT(*) FROM {tbl}", tablas=[tbl])[0][0]
    out: Dict[str, Any] = {"cargas": L, "en_base": int(n or 0)}
    if tipo == "prov":
        out["validacion"] = validar_proveedor()
    return out


def importar(tipo: str, archivos: List[Tuple[str, bytes]], usuario: str, progress_cb=None) -> Dict[str, Any]:
    cat.iniciar()
    if tipo not in dom.TIPOS:
        raise ValueError("Tipo de informe no válido")
    if not archivos:
        raise ValueError("Adjunte al menos un archivo")

    co_map = cat.mapa_nit() if tipo == "dian" else None
    reglas_cur = cat.reglas() if tipo == "aux" else None
    pref = cc.lakehouse_prefix()
    ts = time.strftime("%Y%m%d_%H%M%S")
    info, filas, av = [], [], defaultdict(int)
    stratus_keys, nombres = [], []

    for idx_a, (nombre, datos) in enumerate(archivos):
        nombres.append(nombre)
        if progress_cb:
            progress_cb(int(10 + 60 * idx_a / max(1, len(archivos))), f"Leyendo {nombre}…")
        try:
            if tipo == "dian":
                F, a = _imp_dian_con_mapa(io.BytesIO(datos), nombre, co_map or {})
            elif tipo == "prov":
                F, a = _imp_prov(io.BytesIO(datos), nombre)
            elif tipo == "erp":
                F, a = _imp_erp(io.BytesIO(datos), nombre)
            else:
                F, a = _imp_aux_con_reglas(io.BytesIO(datos), nombre, reglas_cur or {})
        except ValueError as e:
            info.append({"archivo": nombre, "filas": 0, "error": str(e)})
            continue
        except Exception as e:
            info.append({"archivo": nombre, "filas": 0, "error": f"No se pudo leer ({str(e)[:80]})"})
            continue

        safe = re.sub(r'[\\/:*?"<>|]', "_", os.path.basename(nombre or "archivo"))
        key_raw = f"{pref}/dian/archivos/tipo_{tipo}/{ts}_{uuid.uuid4().hex[:6]}_{safe}"
        cc.stratus_put(key_raw, datos)
        stratus_keys.append(key_raw)
        filas.extend(F)
        info.append({"archivo": nombre, "filas": len(F)})
        for k, v in a.items():
            if isinstance(v, (int, float)):
                av[k] += v
            else:
                av.setdefault(k + "_l", [])
                av[k + "_l"] = sorted(set(av[k + "_l"]) | set(v))

    if not filas:
        for k in stratus_keys:
            cc.stratus_delete(k)
        raise ValueError("No se leyeron filas. " + " · ".join(f"{x['archivo']}: {x.get('error', 'sin filas')}" for x in info))

    comps = sorted({f["compania"] for f in filas if f.get("compania")})
    meses = sorted({(f.get("fecha") or "")[:7] for f in filas if f.get("fecha")})
    if progress_cb:
        progress_cb(82, "Guardando staging comprimido en Stratus…")
    stage_key = f"{pref}/dian/staging/carga_{ts}_{uuid.uuid4().hex[:8]}.json.gz"
    cc.stratus_put_json_gz(stage_key, filas)
    n_filas = len(filas)
    del filas
    gc.collect()

    row = cc.insert_row(
        "di_cargas",
        {
            "tipo": tipo, "archivo": " · ".join(nombres)[:500], "usuario": usuario, "cargado_en": dom.ahora(),
            "n": n_filas, "companias": json.dumps(comps)[:9000], "meses": json.dumps(meses)[:9000],
            "avisos": json.dumps({"archivos": info, **av}, ensure_ascii=False)[:9000],
            "estado": "Por publicar", "stage_key": stage_key, "stratus_keys": json.dumps(stratus_keys)[:9000],
            "eliminado_por": "", "eliminado_en": "", "publicado_por": "", "publicado_en": "",
        },
    )
    cat._bump_ds()
    return {"carga": _norm_carga(row)}


def publicar(cid: Any, usuario: str, conciliar: bool = False) -> Dict[str, Any]:
    """Publica una carga «Por publicar» escribiendo particiones Parquet ZSTD inmutables en Stratus."""
    cat.iniciar()
    cid_s = str(cid).strip()
    k = detalle_carga(cid_s)
    if k["estado"] != "Por publicar":
        raise ValueError("Solo se publica una carga «Por publicar»")
    tipo = k["tipo"]
    lock_key = f"publicar:{tipo}"
    owner = uuid.uuid4().hex[:12]
    if not lj.acquire_lock(lock_key, owner):
        raise ValueError("Hay otra publicación del mismo tipo en curso. Espere unos segundos.")

    headers_snap = cc.capture_request_headers()
    try:
        with lj.LockHeartbeater(lock_key, owner, headers_snapshot=headers_snap):
            stage_key = k.get("stage_key") or ""
            if not stage_key:
                raise ValueError("No se encontró el archivo temporal de la carga en Stratus")
            filas = cc.stratus_get_json_gz(stage_key, headers_snapshot=headers_snap)
            comps = k.get("companias") or []

            if tipo == "dian":
                por_comp: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
                for f in filas:
                    por_comp[str(f["compania"])].append(f)
                first_id = LH.alloc_ids("di_dian_id", len(filas), headers_snapshot=headers_snap)
                cur_id = first_id
                for co, nuevos in por_comp.items():
                    meses_rep = {(f.get("fecha") or "")[:7] for f in nuevos if f.get("fecha")}
                    prev = LH.query_dicts("SELECT * FROM di_dian", tablas=["di_dian"], particiones_por_tabla={"di_dian": [co]}, headers_snapshot=headers_snap)
                    kept = [r for r in prev if (str(r.get("fecha") or "")[:7]) not in meses_rep]
                    for f in nuevos:
                        val = float(f["total"]) - float(f["iva"])
                        kept.append({
                            "id": cur_id, "carga_id": cid_s, "compania": co, "factura": f["factura"],
                            "tipo_doc": f["tipo_doc"], "cufe": f["cufe"], "prefijo": f["prefijo"],
                            "folio": f["folio"], "fecha": f["fecha"], "nit": f["nit"], "receptor": f["receptor"],
                            "iva": float(f["iva"]), "total": float(f["total"]), "valor": val,
                            "estado": f["estado"], "grupo": f["grupo"],
                        })
                        cur_id += 1
                    LH.write_partition("di_dian", co, kept, bump=False, headers_snapshot=headers_snap)

            elif tipo == "prov":
                prev = LH.query_dicts("SELECT * FROM di_prov", tablas=["di_prov"], headers_snapshot=headers_snap)
                by_f = {str(r["factura"]): r for r in prev}
                for f in filas:
                    by_f[str(f["factura"])] = {
                        "factura": f["factura"], "carga_id": cid_s, "prefijo": f["prefijo"], "consecutivo": f["consecutivo"],
                        "tipo_doc": f["tipo_doc"], "cufe": f["cufe"], "nit": f["nit"], "nombre": f["nombre"],
                        "total": float(f["total"]), "base": float(f["base"]), "fecha": f["fecha"],
                        "estado_dian": f["estado_dian"], "descripcion_dian": f["descripcion_dian"],
                        "estado_factura": f["estado_factura"], "rechazos": int(f["rechazos"]),
                    }
                LH.write_partition("di_prov", "all", list(by_f.values()), bump=False, headers_snapshot=headers_snap)

            elif tipo == "erp":
                first_id = LH.alloc_ids("di_erp_id", len(filas), headers_snapshot=headers_snap)
                cur_id = first_id
                prev = LH.query_dicts("SELECT * FROM di_erp", tablas=["di_erp"], headers_snapshot=headers_snap)
                by_cf = {(str(r["compania"]), str(r["factura"])): r for r in prev}
                for f in filas:
                    co = str(f["compania"])
                    by_cf[(co, str(f["factura"]))] = {
                        "id": cur_id, "carga_id": cid_s, "compania": co, "factura": f["factura"],
                        "prefijo": f["prefijo"], "consecutivo": f["consecutivo"], "batch": f["batch"],
                        "an8": f["an8"], "cliente": f["cliente"], "hc": f["hc"], "proyecto": f["proyecto"],
                        "fecha": f["fecha"], "iva": float(f["iva"]), "total": float(f["total"]),
                        "tipo_doc": f["tipo_doc"], "estado_fe": f["estado_fe"], "usuario": f["usuario"],
                    }
                    cur_id += 1
                LH.write_partition("di_erp", "all", list(by_cf.values()), bump=False, headers_snapshot=headers_snap)

            else:  # aux — particionado por mes: evita micro-archivos y reemplaza limpiamente por (compania, mes)
                por_mes: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
                for f in filas:
                    m_key = str(f.get("mes") or (f.get("fecha") or "")[:7] or "sin_mes")
                    por_mes[m_key].append(f)
                first_id = LH.alloc_ids("di_aux_id", len(filas), headers_snapshot=headers_snap)
                cur_id = first_id
                viejos_ids: set = set()
                c2u, _, _ = cat.unidades()
                unidades_afect: set = set()
                LH.refresh_manifest(force=True, headers_snapshot=headers_snap)
                for mes_, nuevos in por_mes.items():
                    comps_mes = {str(f["compania"]) for f in nuevos}
                    prev = LH.query_dicts(
                        "SELECT * FROM di_aux",
                        tablas=["di_aux"],
                        particiones_por_tabla={"di_aux": [mes_]},
                        headers_snapshot=headers_snap,
                    )
                    kept = []
                    for r in prev:
                        co_r = str(r.get("compania") or "")
                        if co_r in comps_mes:
                            viejos_ids.add(int(r["id"]))
                            unidades_afect.add(c2u.get(co_r, co_r))
                        else:
                            kept.append(r)
                    for f in nuevos:
                        kept.append({"id": cur_id, "carga_id": cid_s, **f})
                        cur_id += 1
                    LH.write_partition("di_aux", mes_, kept, bump=False, headers_snapshot=headers_snap)

                if viejos_ids:
                    # Limpiar cruces manuales y resultados de movimientos que fueron reemplazados
                    ex_man = [r["ROWID"] for r in cat.listar_manual() if r["aux_id"] in viejos_ids and r.get("ROWID")]
                    if ex_man:
                        cc.delete_by_rowids("lh_manual", ex_man, headers_snapshot=headers_snap)
                    for b in sorted({res_mov_bucket(u) for u in unidades_afect}):
                        with lj.with_lock(
                            f"bucket:di_res_mov:{b}",
                            wait_sec=15.0,
                            busy_msg="Otro proceso está actualizando movimientos en el mismo segmento. Intente en unos segundos.",
                            headers_snapshot=headers_snap,
                        ):
                            LH.refresh_manifest(force=True, headers_snapshot=headers_snap)
                            rm_prev = LH.query_dicts("SELECT * FROM di_res_mov", tablas=["di_res_mov"], particiones_por_tabla={"di_res_mov": [b]}, headers_snapshot=headers_snap)
                            rm_kept = [r for r in rm_prev if int(r["aux_id"]) not in viejos_ids]
                            if len(rm_kept) != len(rm_prev):
                                LH.write_partition("di_res_mov", b, rm_kept, bump=False, headers_snapshot=headers_snap)

            cc.update_row(
                "di_cargas",
                {"ROWID": cid_s, "estado": "Publicada", "publicado_por": usuario, "publicado_en": dom.ahora()},
                headers_snapshot=headers_snap,
            )
            cc.stratus_delete(stage_key, headers_snapshot=headers_snap)
            with _STAGE_LOCK:
                _STAGE_CACHE.pop(stage_key, None)
            LH.bump_version(headers_snapshot=headers_snap)
            cat._bump_ds()

        afect = comps or sorted({
            str(r[0]) for r in LH.query_tuples(
                "SELECT DISTINCT compania FROM di_aux UNION SELECT DISTINCT compania FROM di_dian",
                tablas=["di_aux", "di_dian"],
            ) if r[0]
        })
        from modulos.dian import conciliador
        res = conciliador.ejecutar(afect, usuario) if conciliar and afect else {"companias": []}
        return {"ok": True, "companias": afect, "conciliador": res["companias"]}
    finally:
        lj.release_lock(lock_key, owner, headers_snapshot=headers_snap)


def descartar(cid: Any) -> Dict[str, Any]:
    cat.iniciar()
    cid_s = str(cid).strip()
    k = detalle_carga(cid_s)
    if k["estado"] != "Por publicar":
        raise ValueError("Solo se descarta una carga «Por publicar»")
    if k.get("stage_key"):
        cc.stratus_delete(k["stage_key"])
        with _STAGE_LOCK:
            _STAGE_CACHE.pop(k["stage_key"], None)
    cc.update_row("di_cargas", {"ROWID": cid_s, "estado": "Descartada"})
    cat._bump_ds()
    return {"ok": True}


def eliminar_carga(cid: Any, usuario: str) -> Dict[str, Any]:
    cat.iniciar()
    cid_s = str(cid).strip()
    k = detalle_carga(cid_s)
    if k["estado"] != "Publicada":
        raise ValueError("Solo se elimina una carga publicada (una «Por publicar» se descarta)")
    tipo = k["tipo"]
    tbl = {"dian": "di_dian", "prov": "di_prov", "erp": "di_erp", "aux": "di_aux"}[tipo]
    headers_snap = cc.capture_request_headers()
    with lj.with_lock(
        f"publicar:{tipo}",
        busy_msg="Hay otra publicación o eliminación del mismo tipo en curso. Espere unos segundos.",
        headers_snapshot=headers_snap,
    ):
        # Re-verificar estado dentro del lock para evitar doble eliminación concurrente
        k_act = detalle_carga(cid_s)
        if k_act["estado"] != "Publicada":
            raise ValueError("La carga ya fue eliminada o modificada por otro proceso")
        entries = LH.refresh_manifest(force=True, headers_snapshot=headers_snap)
        parts = [e["particion"] for e in entries.values() if e["tabla"] == tbl]
        eliminadas = 0
        viejos_ids: set = set()
        for p in parts:
            rows = LH.query_dicts(f"SELECT * FROM {tbl}", tablas=[tbl], particiones_por_tabla={tbl: [p]}, headers_snapshot=headers_snap)
            kept = [r for r in rows if str(r.get("carga_id") or "") != cid_s]
            if len(kept) != len(rows):
                if tbl == "di_aux":
                    viejos_ids.update(int(r["id"]) for r in rows if str(r.get("carga_id") or "") == cid_s)
                eliminadas += len(rows) - len(kept)
                LH.write_partition(tbl, p, kept, bump=False, headers_snapshot=headers_snap)

        if viejos_ids:
            ex_man = [r["ROWID"] for r in cat.listar_manual() if r["aux_id"] in viejos_ids and r.get("ROWID")]
            if ex_man:
                cc.delete_by_rowids("lh_manual", ex_man, headers_snapshot=headers_snap)
            for p in sorted({e["particion"] for e in entries.values() if e["tabla"] == "di_res_mov"}):
                with lj.with_lock(
                    f"bucket:di_res_mov:{p}",
                    wait_sec=15.0,
                    busy_msg="Otro proceso está actualizando movimientos en el mismo segmento. Intente en unos segundos.",
                    headers_snapshot=headers_snap,
                ):
                    LH.refresh_manifest(force=True, headers_snapshot=headers_snap)
                    rm = LH.query_dicts("SELECT * FROM di_res_mov", tablas=["di_res_mov"], particiones_por_tabla={"di_res_mov": [p]}, headers_snapshot=headers_snap)
                    rm_k = [r for r in rm if int(r["aux_id"]) not in viejos_ids]
                    if len(rm_k) != len(rm):
                        LH.write_partition("di_res_mov", p, rm_k, bump=False, headers_snapshot=headers_snap)

        cc.update_row(
            "di_cargas",
            {"ROWID": cid_s, "estado": "Eliminada", "eliminado_por": usuario, "eliminado_en": dom.ahora()},
            headers_snapshot=headers_snap,
        )
        LH.bump_version(headers_snapshot=headers_snap)
        cat._bump_ds()
        return {"ok": True, "filas": eliminadas}


def resumen_carga(tipo: str, L: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    n = lambda x: float(x or 0)
    if tipo == "dian":
        nc = [f for f in L if dom.es_nota_credito(f.get("tipo_doc"))]
        fa = [f for f in L if not dom.es_nota_credito(f.get("tipo_doc"))]
        return [
            {"t": "Facturas", "v": len(fa), "n": 1},
            {"t": "Notas crédito", "v": len(nc), "n": 1},
            {"t": "Valor facturas (Total − IVA)", "v": sum(n(f.get("valor")) for f in fa)},
            {"t": "Valor notas crédito (Total − IVA)", "v": -sum(abs(n(f.get("valor"))) for f in nc)},
            {"t": "Total importado", "v": sum(n(f.get("total")) for f in L)},
            {"t": "IVA", "v": sum(n(f.get("iva")) for f in L)},
            {"t": "Valor DIAN (facturas − notas)", "v": sum(n(f.get("valor")) for f in fa) - sum(n(f.get("valor")) for f in nc), "p": 1},
        ]
    if tipo == "prov":
        return [
            {"t": "Facturas", "v": len(L), "n": 1},
            {"t": "Total factura", "v": sum(n(f.get("total")) for f in L), "p": 1},
            {"t": "Base imponible", "v": sum(n(f.get("base")) for f in L)},
            {"t": "Con rechazos", "v": sum(1 for f in L if n(f.get("rechazos")) > 0), "n": 1},
        ]
    if tipo == "erp":
        return [
            {"t": "Facturas", "v": len(L), "n": 1},
            {"t": "BATCH", "v": len({(f.get("compania"), f.get("batch")) for f in L}), "n": 1},
            {"t": "Total", "v": sum(n(f.get("total")) for f in L), "p": 1},
            {"t": "IVA", "v": sum(n(f.get("iva")) for f in L)},
        ]
    deb = sum(abs(n(f.get("debito"))) for f in L)
    cre = sum(abs(n(f.get("credito"))) for f in L)
    return [
        {"t": "Movimientos", "v": len(L), "n": 1},
        {"t": "Cuentas", "v": len({f.get("cuenta_contable") for f in L}), "n": 1},
        {"t": "Créditos", "v": cre},
        {"t": "Débitos", "v": deb},
        {"t": "Ingreso neto (crédito − débito)", "v": cre - deb, "p": 1},
    ]


def filas_todas(cid: Any, q: str = "") -> Tuple[Dict[str, Any], List[Tuple[str, str]], List[Dict[str, Any]]]:
    k = detalle_carga(cid)
    C = COLS[k["tipo"]]
    tbl = {"dian": "di_dian", "prov": "di_prov", "erp": "di_erp", "aux": "di_aux"}[k["tipo"]]
    if k["estado"] == "Por publicar":
        sk = k["stage_key"]
        with _STAGE_LOCK:
            L = _STAGE_CACHE.get(sk)
        if L is None:
            L = cc.stratus_get_json_gz(sk) if sk else []
            with _STAGE_LOCK:
                if len(_STAGE_CACHE) >= 2:
                    _STAGE_CACHE.clear()
                _STAGE_CACHE[sk] = L
        L = list(L)
    else:
        L = LH.query_dicts(f"SELECT * FROM {tbl} WHERE carga_id=?", [str(k["id"])], tablas=[tbl])
    if k["tipo"] == "dian":
        for f in L:
            f.setdefault("valor", float(f.get("total") or 0) - float(f.get("iva") or 0))
    ql = (q or "").lower().strip()
    if ql:
        L = [f for f in L if ql in " ".join(str(f.get(x) or "") for x, _ in C).lower()]
    return k, C, L


def filas_carga(cid: Any, pagina: int = 1, q: str = "", por_pagina: int = 200) -> Dict[str, Any]:
    cat.iniciar()
    k, C, L = filas_todas(cid, q)
    tot = {x: round(sum(float(f.get(x) or 0) for f in L), 2) for x, _ in C if x in NUM_COLS and x != "rechazos"}
    res = resumen_carga(k["tipo"], L)
    P = max(1, -(-len(L) // por_pagina))
    pagina = min(max(1, int(pagina or 1)), P)
    return {
        "carga": k,
        "columnas": [{"k": x, "t": t_, "num": x in NUM_COLS} for x, t_ in C],
        "filas": [{x: f.get(x) for x, _ in C} for f in L[(pagina - 1) * por_pagina : pagina * por_pagina]],
        "total": len(L), "pagina": pagina, "paginas": P, "totales": tot, "resumen": res,
    }


def validar_proveedor() -> Dict[str, Any]:
    """Proveedor vs DIAN por factura ejecutado en DuckDB sobre Parquet (~30 ms)."""
    cat.iniciar()
    tol = cat.reglas()["tolerancia"]
    D = {
        r["factura"]: r
        for r in LH.query_dicts("SELECT compania, factura, fecha, total, receptor FROM di_dian", tablas=["di_dian"])
    }
    P = {
        r["factura"]: r
        for r in LH.query_dicts("SELECT factura, fecha, total, nombre, descripcion_dian FROM di_prov", tablas=["di_prov"])
    }
    if not P:
        return {"hay_proveedor": False, "conteo": {}, "diferencias": []}
    CO = cat.unidades()[1]
    dif, n = [], defaultdict(int)
    for f in set(D) | set(P):
        d, p = D.get(f), P.get(f)
        e = (
            "Igual"
            if d and p and abs(float(d["total"]) - float(p["total"])) <= tol
            else ("Valor distinto" if d and p else ("Solo en DIAN" if d else "Solo en proveedor"))
        )
        n[e] += 1
        if e != "Igual":
            dif.append({
                "factura": f, "estado": e, "compania": (d or {}).get("compania", ""),
                "nombre_compania": CO.get((d or {}).get("compania", ""), ""),
                "fecha": (d or p)["fecha"],
                "total_dian": d["total"] if d else None,
                "total_proveedor": p["total"] if p else None,
                "cliente": (d or {}).get("receptor") or (p or {}).get("nombre", ""),
                "descripcion_dian": (p or {}).get("descripcion_dian", ""),
            })
    dif.sort(key=lambda x: (x["estado"], x["fecha"] or "", x["factura"]))
    return {"hay_proveedor": True, "conteo": dict(n), "diferencias": dif[:5000], "n_diferencias": len(dif)}
