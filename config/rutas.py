"""Carpeta de datos de la versión de prueba:  datos/dian (base y archivos) y datos/sistema (se crea sola)."""
import os, tempfile
BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATOS = os.path.join(BASE, "datos")
CARPETAS = {"sistema": "sistema", "dian": "dian"}

def carpeta(modulo):
    """Carpeta de datos del módulo (la crea si no existe; usa /tmp si el FS es de solo lectura)."""
    p = os.path.join(DATOS, CARPETAS[modulo])
    try:
        os.makedirs(p, exist_ok=True)
        return p
    except OSError:
        p_tmp = os.path.join(tempfile.gettempdir(), "workspace_dian_datos", CARPETAS[modulo])
        os.makedirs(p_tmp, exist_ok=True)
        return p_tmp

def ruta(modulo, *partes):
    """Ruta de un archivo de datos del módulo."""
    return os.path.join(carpeta(modulo), *partes)

def nueva(rel):
    """Ruta (relativa a datos) de un archivo de una copia de seguridad: aquí no hay lugares viejos."""
    return rel.replace("\\", "/")
