"""Motor de conciliación DIAN sobre Catalyst Lakehouse (lectura DuckDB + escritura atómica Parquet en Stratus)."""
import contextlib
import gc
import json
import time
import uuid
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from core import catalyst_client as cc
from core import locks_jobs as lj
from modulos.dian import catalogos as cat
from modulos.dian import dominio as dom
from modulos.dian import gestion as gest
from modulos.dian.schema import LH, replace_res_mov_compania, res_mov_bucket


def motor_manual() -> str:
    from modulos.dian import motor
    return motor.ETAPA_MANUAL


def no_transmitida(comp: str, factura_: str) -> Optional[Dict[str, Any]]:
    if LH.query_tuples(
        "SELECT 1 FROM di_dian WHERE compania=? AND factura=? LIMIT 1",
        [comp, factura_],
        tablas=["di_dian"],
        particiones_por_tabla={"di_dian": [comp]},
    ):
        return None
    rows = LH.query_dicts("SELECT * FROM di_prov WHERE factura=? LIMIT 1", [factura_], tablas=["di_prov"])
    return rows[0] if rows else None


def _base_trabajo(comp: str, codigos: List[str], pr_map: Optional[Dict[str, str]] = None, headers_snapshot=None):
    """Arma el DataFrame de entrada al motor para una unidad leyendo sus particiones Parquet con DuckDB."""
    cods = codigos or [comp]
    ph = ",".join("?" * len(cods))

    A = LH.query_dicts(
        f"SELECT * FROM di_aux WHERE compania IN ({ph}) ORDER BY fecha, id",
        cods,
        tablas=["di_aux"],
        headers_snapshot=headers_snapshot,
    )
    erp_rows = LH.query_dicts(
        f"SELECT compania, batch, factura, an8, usuario FROM di_erp WHERE compania IN ({ph})",
        cods,
        tablas=["di_erp"],
        headers_snapshot=headers_snapshot,
    )
    ERP = defaultdict(list)
    EU: Dict[str, str] = {}
    for r in erp_rows:
        ERP[(str(r["compania"]), str(r.get("batch") or ""))].append((str(r["factura"]), str(r.get("an8") or "")))
        EU[str(r["factura"])] = str(r.get("usuario") or "")

    DD = {
        str(r["factura"]): r
        for r in LH.query_dicts(
            "SELECT * FROM di_dian WHERE compania=?",
            [comp],
            tablas=["di_dian"],
            particiones_por_tabla={"di_dian": [comp]},
            headers_snapshot=headers_snapshot,
        )
    }
    PR = pr_map if pr_map is not None else {
        str(r["factura"]): str(r.get("descripcion_dian") or "")
        for r in LH.query_dicts("SELECT factura, descripcion_dian FROM di_prov", tablas=["di_prov"], headers_snapshot=headers_snapshot)
    }

    amb = 0
    filas = []
    for r in A:
        cand = ERP.get((str(r["compania"]), str(r.get("batch") or "")), [])
        F = ""
        if len({x[0] for x in cand}) == 1:
            F = cand[0][0]
        elif cand:
            c1 = {x[0] for x in cand if x[1] and x[1] == str(r.get("an8") or "")}
            if len(c1) == 1:
                F = c1.pop()
            else:
                nt = dom.nit_de_texto(r.get("descripcion_an8"))
                c2 = {x[0] for x in cand if (DD.get(x[0]) or {}).get("nit") == nt} if nt else set()
                if len(c2) == 1:
                    F = c2.pop()
                else:
                    amb += 1
        d = DD.get(F) or {}
        filas.append({
            "_id": int(r["id"]), "COMPANIA": r["compania"], "SUC": r["sucursal"], "CIU": r["ciudad"],
            "GLAID": r["codigo_cuenta"], "AN8": r["an8"], "CEDULANOMBRE": r["descripcion_an8"],
            "FECHA": r["fecha"], "LB": r["libro"], "CUENT": r["codigo_cuenta"], "GLDOC": r["documento"],
            "GLGL": r["descripcion_cuenta"], "DOC": r["tipo_documento"], "HC": r["proyecto"],
            "PROYECTO": r["proyecto"], "BATCH": r["batch"], "No FACTURA": F,
            "CONCEPTO": r["descripcion_batch"], "CTA CONTABLE": r["cuenta_contable"],
            "INI": float(r.get("inicial") or 0), "DEB": abs(float(r.get("debito") or 0)),
            "CRE": -abs(float(r.get("credito") or 0)),
            "SALDO": -dom.ingreso_de(r.get("inicial"), r.get("debito"), r.get("credito")),
            "Valor DIAN": float(d.get("valor") or 0.0) if F else 0.0,
            "Estado DIAN": (PR.get(F) or d.get("estado") or "") if F else "",
            "USUARIO": r["usuario"], "NIT": dom.nit_de_texto(r.get("descripcion_an8")),
        })
    return pd.DataFrame(filas), amb, DD, EU


def ejecutar(
    companias_=None,
    usuario: str = "",
    reglas_=None,
    margen: int = 0,
    solo_manual: bool = False,
    conservar: bool = True,
    progress_cb=None,
    owner_job_id=None,
    _skip_lock: bool = False,
) -> Dict[str, Any]:
    """Ejecuta el motor de conciliación y persiste 2 archivos Parquet atómicos por compañía en Stratus."""
    from modulos.dian import motor
    from modulos.dian.motor import REGLAS_DEF

    cat.iniciar()
    R = cat.reglas()
    out, compact_out = [], []
    rg = [k for k in (reglas_ if reglas_ is not None else REGLAS_DEF) if k in REGLAS_DEF]
    if not rg and not solo_manual:
        raise ValueError("Escoja al menos una condición del conciliador")
    margen = max(0, min(31, int(dom.num(margen))))

    c2u, NOM, CODS = cat.unidades()
    if companias_:
        objetivo = list(dict.fromkeys(cat.uni(x) for x in companias_ if cat.uni(x)))
    else:
        aux_c = {c2u.get(str(r[0]), str(r[0])) for r in LH.query_tuples("SELECT DISTINCT compania FROM di_aux", tablas=["di_aux"]) if r[0]}
        dian_c = {str(r[0]) for r in LH.query_tuples("SELECT DISTINCT compania FROM di_dian", tablas=["di_dian"]) if r[0]}
        objetivo = sorted(aux_c | dian_c)
    if not objetivo:
        raise ValueError("No hay auxiliar ni Informe DIAN cargados")

    total = len(objetivo)
    headers_snap = cc.capture_request_headers()

    def _report(pct, etapa, extra=None):
        if progress_cb:
            try:
                progress_cb(max(0, min(100, int(pct))), etapa, extra or {})
            except Exception:
                pass

    _report(2, f"Preparando conciliación de {total} compañía(s)…", {"total": total, "indice": 0, "companias": []})

    comp_cfg = {c["compania"]: c for c in cat.companias()["companias"]}
    prov_rows = LH.query_dicts("SELECT factura, total, descripcion_dian FROM di_prov", tablas=["di_prov"], headers_snapshot=headers_snap)
    PV = {str(r["factura"]): {"factura": str(r["factura"]), "total": float(r.get("total") or 0)} for r in prov_rows if r.get("factura")}
    PR = {str(r["factura"]): str(r.get("descripcion_dian") or "") for r in prov_rows if r.get("factura")}
    del prov_rows
    UM = {int(r["aux_id"]): str(r["usuario"]) for r in cat.listar_usu_manual()}
    runs_ex = cat.listar_runs()
    AREA = cat.Areas()

    for idx, comp in enumerate(objetivo):
        et_nom = f"{comp} · {NOM[comp]}" if NOM.get(comp) else comp
        base_pct = int(idx / total * 100)
        span = 100.0 / total
        t0 = time.perf_counter()
        p0 = cc.perf_snapshot() if cc.perf_enabled() else None
        _report(max(2, base_pct), f"({idx + 1}/{total}) {et_nom}: leyendo movimientos y facturas…", {"total": total, "indice": idx + 1, "compania": comp, "companias": list(compact_out)})

        lock_key = f"ejecutar:{comp}"
        owner = str(owner_job_id or "").strip() or uuid.uuid4().hex[:12]
        lock_ctx = (
            contextlib.nullcontext()
            if _skip_lock
            else lj.with_lock(
                lock_key,
                owner_job_id=owner,
                busy_msg=f"La compañía {comp} ya se está conciliando en otro proceso",
                headers_snapshot=headers_snap,
            )
        )
        with lock_ctx:
                cods = CODS.get(comp) or [comp]
                CO = next((comp_cfg[c_] for c_ in cods if c_ in comp_cfg and float(comp_cfg[c_].get("factor") or 1.0) < 1), None)
                esp = (CO["compania"], float(CO["factor"]), (CO.get("docs_factor") or "").split()) if CO else None
                df, amb, DD, EU = _base_trabajo(comp, cods, pr_map=PR, headers_snapshot=headers_snap)

                pos = {int(x): i for i, x in enumerate(df["_id"])} if len(df) else {}
                man_rows = cat.listar_manual(comp)
                MAN = {pos[r["aux_id"]]: r["factura"] for r in man_rows if r["aux_id"] in pos}
                MANF = {r["factura"]: r["factor"] for r in man_rows if r["factor"] > 0}
                MANNT = {F for F in set(MAN.values()) if F not in DD and F in PV}

                PREV, PFAC, PEXT, PANUL = {}, {}, defaultdict(list), {}
                if conservar:
                    old_rm = LH.query_dicts(
                        "SELECT aux_id, factura, estado, etapa, observacion FROM di_res_mov WHERE compania=? AND COALESCE(etapa,'')<>'' AND etapa<>? AND estado IN ('Facturado','No facturado')",
                        [comp, motor.ETAPA_MANUAL],
                        tablas=["di_res_mov"],
                        particiones_por_tabla={"di_res_mov": [res_mov_bucket(comp)]},
                        headers_snapshot=headers_snap,
                    )
                    for r in old_rm:
                        aid = int(r["aux_id"])
                        if aid not in pos:
                            continue
                        et = str(r.get("etapa") or "")
                        if et in dom.ANULES:
                            if dom.es_libro_aa(df["LB"].iat[pos[aid]]):
                                PANUL[pos[aid]] = (str(r.get("factura") or ""), et, str(r.get("observacion") or ""))
                            continue
                        PREV[pos[aid]] = (str(r.get("factura") or ""), et, str(r.get("estado") or "") == "No facturado")

                    old_rf = LH.query_dicts(
                        "SELECT factura, valor_dian, esperado, observacion FROM di_res_fact WHERE compania=?",
                        [comp],
                        tablas=["di_res_fact"],
                        particiones_por_tabla={"di_res_fact": [comp]},
                        headers_snapshot=headers_snap,
                    )
                    for r in old_rf:
                        v, e = abs(float(r.get("valor_dian") or 0)), abs(float(r.get("esperado") or 0))
                        if v > 0.005 and 0.005 < e < v - 0.005:
                            PFAC[str(r["factura"])] = round(e / v, 6)
                        o = str(r.get("observacion") or "")
                        if o.startswith("Cruza junto con "):
                            PEXT[o[len("Cruza junto con "):].split(":")[0]].append(str(r["factura"]))

                t_read = time.perf_counter()
                _report(int(base_pct + span * 0.25), f"({idx + 1}/{total}) {et_nom}: aplicando reglas de cruce…", {"total": total, "indice": idx + 1, "compania": comp, "companias": list(compact_out)})

                res_f, res_m, resumen = [], [], defaultdict(int)
                n_anul = 0
                if len(df):
                    ctx, val, det = motor.ejecutar(
                        df.drop(columns=["_id"]), R["tolerancia"], esp, MAN,
                        {k: float(v["valor"]) for k, v in DD.items()}, rg,
                        {k: {"valor": float(v["valor"]), "nit": v["nit"], "fecha": v["fecha"]} for k, v in DD.items()},
                        margen, {k for k, v in DD.items() if dom.es_nota_credito(v["tipo_doc"])},
                        MANF, PREV, PFAC, dict(PEXT), MANNT,
                    )
                    ids = [int(x) for x in df["_id"].tolist()]
                    us = [UM.get(ids[i], u) for i, u in enumerate(df["USUARIO"].tolist())]
                    for i, (F, est, dif, etapa, obs) in enumerate(det):
                        res_m.append((ids[i], comp, F, est, round(float(dif), 2), etapa, obs[:500], AREA[us[i]]))
                    for i, (F0, et, ob) in PANUL.items():
                        t = res_m[i]
                        if not t[5]:
                            res_m[i] = (t[0], t[1], F0, "Facturado", 0.0, et, ob or et, t[7])
                    n_anul = dom.anulaciones(df, res_m, R["tolerancia"]) if "anul" in rg else 0
                    mov_u = defaultdict(str)
                    for i, (F, *_r) in enumerate(det):
                        if F and not mov_u[F]:
                            mov_u[F] = us[i]
                    for x in val["resumen"]:
                        F = x["No FACTURA"]
                        d = DD.get(F) or {}
                        u = AREA.quien(EU.get(F), mov_u.get(F, ""))
                        res_f.append(dom.rf_tuple(
                            comp, F, d, float(d["valor"]) if d else x["Valor DIAN"], x["Valor DIAN esperado"],
                            x["Total Valor Auxiliar"], x["Diferencia"], x["Estado"], x["Variable que identificó"],
                            x["Observación"], x["Cantidad de movimientos"], u, AREA[u], PV, R["tolerancia"],
                        ))
                    RFk = {x[1]: x for x in res_f}
                    GD = defaultdict(set)
                    for i, F0 in enumerate(df["No FACTURA"].tolist()):
                        if F0 and F0 in DD and F0 not in RFk and det[i][0]:
                            GD[F0].add(det[i][0])
                    for F0, gs in GD.items():
                        g_ = sorted(gs)[0]
                        o = RFk.get(g_)
                        if not o:
                            continue
                        d = DD[F0]
                        u = EU.get(F0) or mov_u.get(g_, "")
                        res_f.append(dom.rf_tuple(
                            comp, F0, d, float(d["valor"]), float(d["valor"]), 0.0,
                            0.0 if o[11] == "Facturado" else float(d["valor"]), o[11], o[12],
                            f"Sus movimientos quedaron en el cruce de {g_} ({o[12]})", 0, u, AREA[u], PV, R["tolerancia"],
                        ))
                    for g_, extra in getattr(ctx, "grupo_extra", {}).items():
                        o = RFk.get(g_)
                        for F0 in extra:
                            if F0 in RFk or F0 not in DD or not o:
                                continue
                            d = DD[F0]
                            u = EU.get(F0) or mov_u.get(g_, "")
                            res_f.append(dom.rf_tuple(
                                comp, F0, d, float(d["valor"]), float(d["valor"]), 0.0,
                                0.0 if o[11] == "Facturado" else float(d["valor"]), o[11], o[12],
                                f"Cruza junto con {g_}: mismo NIT y día ({o[12]})", 0, u, AREA[u], PV, R["tolerancia"],
                            ))
                    vistas = {x["No FACTURA"] for x in val["resumen"]} | (set(df["No FACTURA"].tolist()) - {""}) | {F for e in getattr(ctx, "grupo_extra", {}).values() for F in e}
                else:
                    vistas = set()

                for F, d in DD.items():
                    if F in vistas:
                        continue
                    u = EU.get(F, "")
                    res_f.append(dom.rf_tuple(
                        comp, F, d, float(d["valor"]), float(d["valor"]), 0.0, float(d["valor"]),
                        dom.SIN_LIBROS, "", "Factura en la DIAN sin movimientos en el auxiliar con su número ni por BATCH",
                        0, u, AREA[u], PV, R["tolerancia"],
                    ))

                pr = defaultdict(int)
                for x in res_f:
                    resumen[x[11]] += 1
                    if x[11] == "Facturado":
                        pr[dom.regla_de(x[12])] += 1
                if len(df) and n_anul:
                    pr["anul"] = n_anul
                resumen["por_regla"] = dict(pr)
                resumen["reglas"] = rg
                resumen["margen"] = margen
                resumen["mov_no_facturado"] = sum(1 for x in res_m if x[3] == "No facturado" and not x[5])
                resumen["batch_ambiguo"] = amb
                resumen["movimientos"] = len(res_m)

                t_motor = time.perf_counter()
                _report(int(base_pct + span * 0.65), f"({idx + 1}/{total}) {et_nom}: guardando Parquet en Stratus…", {"total": total, "indice": idx + 1, "compania": comp, "companias": list(compact_out)})

                rf_dicts = [{
                    "compania": x[0], "factura": x[1], "fecha": x[2], "mes": x[3], "nit": x[4],
                    "receptor": x[5], "tipo_doc": x[6], "valor_dian": x[7], "esperado": x[8],
                    "libros": x[9], "diferencia": x[10], "estado": x[11], "etapa": x[12],
                    "observacion": x[13], "n_mov": x[14], "usuario": x[15], "area": (x[16] or "").upper(),
                    "proveedor": x[17],
                } for x in res_f]
                rm_dicts = [{
                    "aux_id": x[0], "compania": x[1], "factura": x[2], "estado": x[3],
                    "diferencia": x[4], "etapa": x[5], "observacion": x[6], "area": (x[7] or "").upper(),
                } for x in res_m]

                del df, res_f, res_m, DD, EU
                gc.collect()

                # Persistencia atómica: di_res_fact por compañía + di_res_mov en su bucket determinista + di_runs
                LH.write_partition("di_res_fact", comp, rf_dicts, bump=False, headers_snapshot=headers_snap)
                replace_res_mov_compania(comp, rm_dicts, bump=False, headers_snapshot=headers_snap)

                ahora = dom.ahora()
                run_rec = {
                    "run_id": f"lh_{time.strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:6]}",
                    "compania": comp, "usuario": usuario, "ejecutado_en": ahora,
                    "resumen": json.dumps(resumen), "estado": "ACTIVO",
                }
                ex_run = runs_ex.get(comp)
                if ex_run and ex_run.get("ROWID"):
                    cc.update_row("di_runs", {"ROWID": ex_run["ROWID"], **run_rec}, headers_snapshot=headers_snap)
                else:
                    cc.insert_row("di_runs", run_rec, headers_snapshot=headers_snap)

                if p0 is not None:
                    t_end = time.perf_counter()
                    pdiff = cc.perf_diff(p0, cc.perf_snapshot())
                    print(
                        f"[PERF] lakehouse.ejecutar comp={comp} (movs={resumen['movimientos']}, facts={len(rf_dicts)}): "
                        f"lectura={(t_read - t0) * 1000:.0f} ms | motor={(t_motor - t_read) * 1000:.0f} ms | "
                        f"guardado={(t_end - t_motor) * 1000:.0f} ms | total={(t_end - t0) * 1000:.0f} ms | "
                        f"rss_mb={cc.rss_mb()} | {pdiff}",
                        flush=True,
                    )

                out.append({"compania": comp, **resumen})
                compact_out.append({"compania": comp, "Facturado": resumen.get("Facturado", 0), "por_regla": resumen.get("por_regla", {})})
                _report(int((idx + 1) / total * 100), f"({idx + 1}/{total}) {et_nom}: completada", {"total": total, "indice": idx + 1, "compania": comp, "companias": list(compact_out)})

    LH.bump_version(headers_snapshot=headers_snap)
    cat._bump_ds()
    return {"ok": True, "companias": out}


def _reejecutar(comp: str, usuario: str, _skip_lock: bool = False) -> Dict[str, Any]:
    ru = cat.listar_runs().get(comp)
    r = json.loads(ru["resumen"]) if ru and ru.get("resumen") else {}
    return ejecutar([comp], usuario, r.get("reglas"), r.get("margen", 0), solo_manual=r.get("reglas") == [], _skip_lock=_skip_lock)


def cruce_manual(comp: str, factura_: str, aux_ids: List[Any], usuario: str, obs: str = "", factor: bool = False) -> Dict[str, Any]:
    cat.iniciar()
    comp = cat.uni(comp)
    R = cat.reglas()
    ids = [int(i) for i in (aux_ids or []) if str(i).strip().isdigit()]
    if not factura_ or not ids:
        raise ValueError("Seleccione una factura de la DIAN y los movimientos de libros")
    d_rows = LH.query_dicts(
        "SELECT * FROM di_dian WHERE compania=? AND factura=? LIMIT 1",
        [comp, factura_],
        tablas=["di_dian"],
        particiones_por_tabla={"di_dian": [comp]},
    )
    d = d_rows[0] if d_rows else None
    nt = None if d else no_transmitida(comp, factura_)
    if not d and not nt:
        raise ValueError(f"La factura {factura_} no está en el Informe DIAN de la compañía ni en el Informe Proveedor")
    if nt:
        if factor:
            raise ValueError("Una factura no transmitida no se cruza al porcentaje de la compañía")
        d = {"valor": 0.0, "tipo_doc": nt.get("tipo_doc") or ""}

    cods = cat.unidades()[2].get(comp) or [comp]
    cias_cfg = [c for c in cat.companias()["companias"] if c["compania"] in cods and 0 < float(c.get("factor") or 1) < 1]
    fa = (min(float(c["factor"]) for c in cias_cfg) if cias_cfg else None) if factor else None
    if factor and not fa:
        raise ValueError("Esta compañía no tiene factor en la Base de compañías")

    ph_c = ",".join("?" * len(cods))
    ph_i = ",".join("?" * len(ids))
    ing = sum(
        dom.ingreso_de(r[0], r[1], r[2])
        for r in LH.query_tuples(
            f"SELECT inicial, debito, credito FROM di_aux WHERE compania IN ({ph_c}) AND id IN ({ph_i})",
            cods + ids,
            tablas=["di_aux"],
        )
    )
    sg = -1 if dom.es_nota_credito(d["tipo_doc"]) else 1
    esp = sg * float(d["valor"]) * (fa or 1)
    if abs(round(ing - esp, 2)) > R["tolerancia"]:
        raise ValueError(
            (f"Los movimientos suman {ing:,.2f} y el {fa * 100:g} % de la factura {factura_} es {esp:,.2f}" if fa else
             f"Los movimientos suman {ing:,.2f} y la factura {factura_} no fue transmitida (Valor DIAN 0): deben compensarse" if nt else
             f"Los movimientos suman {ing:,.2f} y la factura {factura_} vale {esp:,.2f} (Total − IVA)") + ("" if nt else ": no cuadran")
        )

    headers_snap = cc.capture_request_headers()
    with lj.with_lock(
        f"ejecutar:{comp}",
        busy_msg=f"La compañía {comp} está siendo conciliada o modificada en otro proceso. Espere unos segundos.",
        headers_snapshot=headers_snap,
    ):
        ex_map = {r["aux_id"]: r["ROWID"] for r in cat.listar_manual() if r.get("ROWID")}
        to_ins, to_upd = [], []
        ahora = dom.ahora()
        for aid in ids:
            rec = {
                "aux_id": aid, "compania": comp, "factura": factura_, "usuario": usuario,
                "creado_en": ahora, "observacion": obs[:300], "factor": fa or 0.0,
            }
            if aid in ex_map:
                to_upd.append({"ROWID": ex_map[aid], **rec})
            else:
                to_ins.append(rec)
        if to_upd:
            cc.update_rows("lh_manual", to_upd, headers_snapshot=headers_snap)
        if to_ins:
            cc.insert_rows("lh_manual", to_ins, headers_snapshot=headers_snap)
        cat._bump_ds()
        gest.registrar_nota_sistema(
            comp, "factura", factura_,
            f"Cruce manual{f' al {fa * 100:g} %' if fa else ''}{' (no transmitida: creación y reverso)' if nt else ''} con {len(ids)} movimiento(s){' · ' + obs if obs else ''}",
            usuario,
        )
        return _reejecutar(comp, usuario, _skip_lock=True)


def deshacer_manual(comp: str, factura_: str, usuario: str) -> Dict[str, Any]:
    cat.iniciar()
    comp = cat.uni(comp)
    headers_snap = cc.capture_request_headers()
    with lj.with_lock(
        f"ejecutar:{comp}",
        busy_msg=f"La compañía {comp} está siendo conciliada o modificada en otro proceso. Espere unos segundos.",
        headers_snapshot=headers_snap,
    ):
        cat.invalidar_catalogos()
        rids = [r["ROWID"] for r in cat.listar_manual(comp) if r["factura"] == factura_ and r.get("ROWID")]
        if not rids:
            raise ValueError("Esa factura no tiene cruce manual")
        cc.delete_by_rowids("lh_manual", rids, headers_snapshot=headers_snap)
        cat._bump_ds()
        gest.registrar_nota_sistema(comp, "factura", factura_, "Se deshizo el cruce manual", usuario)
        return _reejecutar(comp, usuario, _skip_lock=True)


def quitar_propuestas(comp: str, usuario: str) -> Dict[str, Any]:
    cat.iniciar()
    comp = cat.uni(comp)
    if not comp:
        raise ValueError("Abra una compañía para quitar sus propuestas")
    et_man = motor_manual()
    headers_snap = cc.capture_request_headers()

    def _contar_auto():
        m = LH.query_tuples(
            "SELECT COUNT(*) FROM di_res_mov WHERE compania=? AND COALESCE(etapa,'')<>'' AND etapa<>?",
            [comp, et_man],
            tablas=["di_res_mov"],
            particiones_por_tabla={"di_res_mov": [res_mov_bucket(comp)]},
            headers_snapshot=headers_snap,
        )[0][0]
        f = LH.query_tuples(
            "SELECT COUNT(*) FROM di_res_fact WHERE compania=? AND estado='Facturado' AND etapa<>?",
            [comp, et_man],
            tablas=["di_res_fact"],
            particiones_por_tabla={"di_res_fact": [comp]},
            headers_snapshot=headers_snap,
        )[0][0]
        return int(m or 0) + int(f or 0)

    with lj.with_lock(
        f"ejecutar:{comp}",
        busy_msg=f"La compañía {comp} está siendo conciliada o modificada en otro proceso. Espere unos segundos.",
        headers_snapshot=headers_snap,
    ):
        antes = _contar_auto()
        if antes == 0:
            ru = cat.listar_runs().get(comp)
            res_cur = json.loads(ru["resumen"]) if ru and ru.get("resumen") else {}
            return {"ok": True, "quedan_manuales": res_cur.get("Facturado", 0), "quitados": 0, "quedan_auto": 0}
        r = ejecutar([comp], usuario, [], 0, solo_manual=True, conservar=False, _skip_lock=True)["companias"][0]
        despues = _contar_auto()
        return {"ok": True, "quedan_manuales": r.get("Facturado", 0), "quitados": max(0, antes - despues), "quedan_auto": despues}
