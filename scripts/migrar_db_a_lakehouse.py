"""CLI de migración directa: dian.db (SQLite) → Catalyst Lakehouse (local o Catalyst Stratus + Data Store).

Uso en local (pruebas $0):
    python scripts/migrar_db_a_lakehouse.py --db ..\WorkSpace_DIAN_Prueba\datos\dian\dian.db --mode local

Uso hacia Catalyst Development (con `catalyst serve` o entorno Catalyst activo):
    python scripts/migrar_db_a_lakehouse.py --db ..\WorkSpace_DIAN_Prueba\datos\dian\dian.db --mode catalyst
"""
import argparse
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


def main():
    ap = argparse.ArgumentParser(description="Migra dian.db hacia WorkSpace DIAN Lakehouse")
    ap.add_argument("--db", required=True, help="Ruta al archivo dian.db origen")
    ap.add_argument("--mode", choices=("local", "catalyst"), default="local")
    ap.add_argument("--local-dir", default="", help="Carpeta local cuando --mode local")
    args = ap.parse_args()

    os.environ["MARVAL_LAKEHOUSE_MODE"] = args.mode
    if args.local_dir:
        os.environ["MARVAL_LOCAL_DATA_DIR"] = os.path.abspath(args.local_dir)

    from modulos.dian import migrador as mig

    def _prog(pct, msg):
        print(f"[{pct:3d}%] {msg}", flush=True)

    res = mig.migrar_desde_sqlite(os.path.abspath(args.db), progress_cb=_prog)
    cuadre = mig.cuadrar_contra_sqlite(os.path.abspath(args.db))
    print("\n=== RESUMEN MIGRACIÓN LAKEHOUSE ===")
    print(json.dumps({"elapsed_ms": res["elapsed_ms"], "parquet": res["parquet"], "datastore": res["datastore"]}, indent=2, ensure_ascii=False))
    print("\n=== CUADRE SQLITE VS LAKEHOUSE ===")
    print(json.dumps(cuadre, indent=2, ensure_ascii=False))
    if not cuadre["ok"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
