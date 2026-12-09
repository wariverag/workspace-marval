# WorkSpace Marval · instrucciones para Claude Code

Lee y sigue siempre estas reglas del proyecto (son las mismas de Copilot):
@.github/copilot-instructions.md

Cómo trabajamos (ramas, Pull Requests, dueños y archivos compartidos):
@COMO_TRABAJAR.md

Para migrar o crear un módulo en el Lakehouse, sigue la skill:
@.agents/skills/lakehouse-nuevo-modulo/SKILL.md

Reglas adicionales para Claude Code:
- Trabaja siempre en una rama, nunca en `main`. No hagas push ni merge sin que te lo pida.
- No leas ni abras `datos/`, archivos `.db`, Excel o PDF reales. Usa solo datos ficticios.
- No ejecutes `catalyst deploy` ni comandos contra Catalyst: el despliegue lo hace solo el responsable.
- Antes de dar por terminado un cambio, corre: `py -3.11 -W ignore -m unittest discover -s pruebas -v`
- Responde en español.