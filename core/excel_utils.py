"""Utilidades compartidas de exportación Excel y respuestas HTTP adjuntas."""
import io
from typing import Any, List, Sequence, Tuple

from flask import send_file

MIME_XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
MIME_CSV = "text/csv; charset=utf-8"


def respuesta_adjunto(nombre: str, datos: bytes, mime: str = MIME_XLSX):
    return send_file(io.BytesIO(datos), as_attachment=True, download_name=nombre, mimetype=mime)


def construir_xlsx(hojas: Sequence[Tuple[str, Sequence[str], Sequence[Sequence[Any]]]]) -> bytes:
    """Genera un .xlsx limpio con encabezados formateados usando openpyxl."""
    import openpyxl
    from openpyxl.styles import Alignment, Font, PatternFill

    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    fill_h = PatternFill("solid", fgColor="1E3A5F")
    font_h = Font(bold=True, color="FFFFFF", size=10)
    align_h = Alignment(horizontal="center", vertical="center", wrap_text=True)

    for titulo, cols, filas in hojas:
        ws = wb.create_sheet(title=str(titulo or "Datos")[:31])
        ws.append(list(cols))
        for idx, _ in enumerate(cols, start=1):
            c = ws.cell(1, idx)
            c.fill = fill_h
            c.font = font_h
            c.alignment = align_h
        for row in filas:
            ws.append(list(row))
        ws.freeze_panes = "A2"
        for idx, col_name in enumerate(cols, start=1):
            letra = openpyxl.utils.get_column_letter(idx)
            ws.column_dimensions[letra].width = max(12, min(42, len(str(col_name)) + 4))

    out = io.BytesIO()
    wb.save(out)
    return out.getvalue()
