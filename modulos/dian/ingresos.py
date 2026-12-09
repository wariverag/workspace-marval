"""Fachada única pública del módulo DIAN (Catalyst Lakehouse).

Reexporta todas las funciones consumidas por las rutas Flask manteniendo compatibilidad 100% con el frontend.
"""
from modulos.dian.cargas import (
    cargas,
    descartar,
    detalle_carga,
    eliminar_carga,
    filas_carga,
    importar,
    publicar,
    validar_proveedor,
)
from modulos.dian.catalogos import (
    asignar_usuario,
    companias,
    conceptos,
    fiscal,
    guardar_ajuste_fe,
    guardar_companias,
    guardar_conceptos,
    guardar_fiscal,
    guardar_puc,
    guardar_reglas,
    guardar_usuarios,
    iniciar,
    leer_param,
    mapa_puc,
    niveles_puc,
    plantilla_param,
    puc,
    reglas,
    uni,
    usuarios,
    usuarios_area,
)
from modulos.dian.conciliador import (
    cruce_manual,
    deshacer_manual,
    ejecutar,
    motor_manual,
    quitar_propuestas,
)
from modulos.dian.consultas import (
    balance_prueba,
    conciliacion_fe,
    conciliaciones,
    detalle_compania,
    gestion_nf,
    movimientos_cuenta,
    reporte,
    tablero,
)
from modulos.dian.exportes import (
    balance_excel,
    conciliacion_fe_excel,
    excel,
    excel_carga,
    gnf_excel,
)
from modulos.dian.gestion import (
    compactar_gestion,
    gestion,
    gnf_importar,
)
from modulos.dian.schema import LH, verificar_esquema


def firma_estado() -> str:
    return LH.firma_estado()
