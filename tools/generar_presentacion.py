"""Presentacion de FuelWatch ES (8 diapositivas, 16:9): moderna, minimalista y visual.

El detalle va en las notas del orador; en pantalla, una idea por diapositiva.
Cifras: resultados reales V01..V11 (03-dic-2026). Se ejecuta desde tools/generar_entregables.py.
"""

from __future__ import annotations

from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
DOCS = RAIZ / "docs"
EVID = DOCS / "evidencias"

# Paleta: noche petroleo (dominante en portada y cierre), ambar de surtidor (acento) y verde azulado (apoyo)
NOCHE = "12202B"
AMBAR = "F5A524"
PETROLEO = "1F8A8A"
BLANCO = "FFFFFF"
TARJETA = "F2F4F5"
TINTA = "1A1F24"
GRIS = "5B6670"
GRIS_CLARO = "AEB8C2"
FUENTE = "Calibri"

DIAS = ["Lun", "Mar", "Mié", "Jue", "Vie", "Sáb", "Dom"]
GASOLEO_A = [1.1791, 0.9655, 0.5203, 0.0471, -0.5634, -0.9577, -1.1910]
GASOLINA_95 = [1.7755, 1.2838, 0.7089, 0.0032, -0.8528, -1.2692, -1.6494]


def generar_presentacion(salida: Path) -> None:
    from PIL import Image as PILImage
    from pptx import Presentation
    from pptx.chart.data import CategoryChartData
    from pptx.dml.color import RGBColor
    from pptx.enum.chart import XL_CHART_TYPE, XL_LABEL_POSITION, XL_LEGEND_POSITION
    from pptx.enum.shapes import MSO_SHAPE
    from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
    from pptx.util import Emu, Inches, Pt

    prs = Presentation()
    prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)
    vacio = prs.slide_layouts[6]

    def color(h: str) -> RGBColor:
        return RGBColor.from_string(h)

    # ---------------------------------------------------------------- utilidades de dibujo
    def fondo(s, c):
        f = s.background.fill
        f.solid()
        f.fore_color.rgb = color(c)

    def texto(s, x, y, w, h, partes, tam=16, c=TINTA, negrita=False, alinear=PP_ALIGN.LEFT, ancla=MSO_ANCHOR.TOP,
              cursiva=False, espacio=6):
        """partes: str, o lista de parrafos; cada parrafo es str o lista de (texto, {opciones})."""
        tb = s.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
        tf = tb.text_frame
        tf.word_wrap = True
        tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
        tf.vertical_anchor = ancla
        parrafos = [partes] if isinstance(partes, str) else partes
        for i, par in enumerate(parrafos):
            p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
            p.alignment = alinear
            p.space_after = Pt(espacio)
            for trozo, op in ([(par, {})] if isinstance(par, str) else par):
                r = p.add_run()
                r.text = trozo
                r.font.name = FUENTE
                r.font.size = Pt(op.get("tam", tam))
                r.font.bold = op.get("negrita", negrita)
                r.font.italic = op.get("cursiva", cursiva)
                r.font.color.rgb = color(op.get("c", c))
        return tb

    def forma(s, tipo, x, y, w, h, relleno, borde=None, radio=None):
        sh = s.shapes.add_shape(tipo, Inches(x), Inches(y), Inches(w), Inches(h))
        sh.fill.solid()
        sh.fill.fore_color.rgb = color(relleno)
        if borde:
            sh.line.color.rgb = color(borde)
            sh.line.width = Pt(1)
        else:
            sh.line.fill.background()
        sh.shadow.inherit = False
        if radio is not None:
            sh.adjustments[0] = radio
        return sh

    def insignia(s, x, y, d, etiqueta, relleno=AMBAR, c=NOCHE, tam=16):
        """Motivo de la presentacion: circulo de color con una letra o numero."""
        o = forma(s, MSO_SHAPE.OVAL, x, y, d, d, relleno)
        tf = o.text_frame
        tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
        tf.vertical_anchor = MSO_ANCHOR.MIDDLE
        p = tf.paragraphs[0]
        p.alignment = PP_ALIGN.CENTER
        r = p.add_run()
        r.text = etiqueta
        r.font.name = FUENTE
        r.font.size = Pt(tam)
        r.font.bold = True
        r.font.color.rgb = color(c)
        return o

    def titulo(s, n, frase, oscuro=False):
        texto(s, 0.6, 0.45, 11.6, 1.0, frase, tam=34, negrita=True, c=BLANCO if oscuro else TINTA,
              ancla=MSO_ANCHOR.MIDDLE)
        texto(s, 12.1, 6.95, 0.7, 0.3, f"{n:02d}", tam=11, c=GRIS_CLARO, alinear=PP_ALIGN.RIGHT)
        texto(s, 0.6, 6.95, 6, 0.3, "FuelWatch ES · DP-750", tam=11, c=GRIS_CLARO)

    def imagen(s, ruta, x, y, w_max, h_max, centrar=True):
        w, h = PILImage.open(ruta).size
        esc = min(Inches(w_max) / w, Inches(h_max) / h)
        ancho, alto = Emu(int(w * esc)), Emu(int(h * esc))
        izq = Inches(x) + ((Inches(w_max) - ancho) // 2 if centrar else 0)
        pic = s.shapes.add_picture(str(ruta), izq, Inches(y), ancho, alto)
        pic.line.color.rgb = color("DDE2E6")
        pic.line.width = Pt(0.75)
        return pic, alto / 914400

    def etiqueta(s, x, y, txt, relleno=NOCHE, c=BLANCO):
        """Chip pequeno superpuesto a una captura."""
        ancho = 0.16 + 0.085 * len(txt)
        chip = forma(s, MSO_SHAPE.ROUNDED_RECTANGLE, x, y, ancho, 0.34, relleno, radio=0.5)
        tf = chip.text_frame
        tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
        tf.vertical_anchor = MSO_ANCHOR.MIDDLE
        p = tf.paragraphs[0]
        p.alignment = PP_ALIGN.CENTER
        r = p.add_run()
        r.text = txt
        r.font.name = FUENTE
        r.font.size = Pt(11)
        r.font.bold = True
        r.font.color.rgb = color(c)

    # ================================================================ 1. Portada
    s = prs.slides.add_slide(vacio)
    fondo(s, NOCHE)
    anillo = s.shapes.add_shape(MSO_SHAPE.OVAL, Inches(7.75), Inches(1.25), Inches(5.0), Inches(5.0))
    anillo.fill.background()
    anillo.line.color.rgb = color(AMBAR)
    anillo.line.width = Pt(3)
    texto(s, 8.15, 2.75, 4.2, 1.1, "11.550", tam=66, negrita=True, c=AMBAR, alinear=PP_ALIGN.CENTER)
    texto(s, 8.15, 3.95, 4.2, 0.9, ["gasolineras vigiladas", "cada día"], tam=18, c=BLANCO, alinear=PP_ALIGN.CENTER,
          espacio=0)
    texto(s, 0.8, 1.6, 7.4, 0.4, "PROYECTO FINAL · DP-750", tam=14, negrita=True, c=AMBAR)
    texto(s, 0.8, 2.1, 6.8, 1.3, "FuelWatch ES", tam=66, negrita=True, c=BLANCO)
    texto(s, 0.8, 3.45, 6.6, 1.2, "Lakehouse de carburantes en Azure Databricks", tam=28, c="DCE6EE")
    texto(s, 0.8, 5.3, 7.2, 0.9, ["Hugo Alcaide", [("Máster Big Data e IA · Tajamar · Diciembre 2026",
                                                    {"c": GRIS_CLARO, "tam": 14})]], tam=18, negrita=True,
          c=BLANCO, espacio=2)
    texto(s, 0.8, 6.55, 7.2, 0.35, "Ejecutado en Databricks Free Edition · 100 % serverless", tam=12, c=GRIS_CLARO,
          cursiva=True)
    s.notes_slide.notes_text_frame.text = (
        "FuelWatch ES es un lakehouse con los precios oficiales de todas las gasolineras de España, unas 11.550 al "
        "día, publicados por el MITECO. Lo he construido en Databricks Free Edition, todo serverless.")

    # ================================================================ 2. Problema
    s = prs.slides.add_slide(vacio)
    fondo(s, BLANCO)
    titulo(s, 2, "¿Es el lunes el mejor día para repostar?")
    texto(s, 0.6, 1.75, 5.6, 3.6, [
        [("Cada lunes, España reporta sus precios al ", {}), ("Boletín Petrolero de la UE", {"negrita": True}),
         (".", {})],
        "La creencia popular dice que ese día las gasolineras bajan el precio.",
        [("Este proyecto no lo supone: ", {}), ("lo mide", {"negrita": True, "c": PETROLEO}),
         (" con datos oficiales.", {})]], tam=20, c=TINTA, espacio=16)
    filas = [("1", "Datos oficiales", "Snapshot diario del MITECO, sin intermediarios"),
             ("2", "Datos fiables", "Cada fichero auditado, cada precio validado"),
             ("3", "Historia correcta", "Correcciones aplicadas y rótulo vigente cada día")]
    for i, (n, cab, desc) in enumerate(filas):
        y = 1.85 + i * 1.5
        forma(s, MSO_SHAPE.ROUNDED_RECTANGLE, 6.9, y - 0.15, 5.85, 1.25, TARJETA, radio=0.12)
        insignia(s, 7.2, y + 0.12, 0.7, n)
        texto(s, 8.15, y + 0.02, 4.4, 0.45, cab, tam=19, negrita=True)
        texto(s, 8.15, y + 0.48, 4.4, 0.5, desc, tam=14, c=GRIS)
    s.notes_slide.notes_text_frame.text = (
        "La pregunta de negocio es el «efecto lunes»: los lunes se reportan los precios a Bruselas y se dice que ese "
        "día bajan. Para responder con rigor hacen falta tres cosas: datos oficiales, datos validados y una historia "
        "correcta, con las correcciones aplicadas y el rótulo que tenía cada estación ese día (SCD2).")

    # ================================================================ 3. Fuentes y procesamiento
    s = prs.slides.add_slide(vacio)
    fondo(s, BLANCO)
    titulo(s, 3, "De una API pública a 344.762 precios verificados")
    pasos = [("API MITECO", "8", "días de snapshots", "16 → 23 nov 2026"),
             ("Bronze", "11.550", "estaciones al día", "JSON intacto como mapa"),
             ("Silver", "43.100", "precios válidos al día", "1 a cuarentena con motivo"),
             ("Gold", "344.762", "filas en la fact", "0 duplicados")]
    ancho, hueco = 2.75, 0.33
    for i, (capa, cifra, unidad, nota) in enumerate(pasos):
        x = 0.6 + i * (ancho + hueco)
        oscuro = i == 3
        forma(s, MSO_SHAPE.ROUNDED_RECTANGLE, x, 1.95, ancho, 3.5, NOCHE if oscuro else TARJETA, radio=0.08)
        texto(s, x + 0.3, 2.25, ancho - 0.6, 0.4, capa.upper(), tam=13, negrita=True,
              c=AMBAR if oscuro else PETROLEO)
        texto(s, x + 0.3, 2.85, ancho - 0.4, 1.0, cifra, tam=44, negrita=True, c=BLANCO if oscuro else TINTA)
        texto(s, x + 0.3, 3.85, ancho - 0.6, 0.5, unidad, tam=16, c=BLANCO if oscuro else TINTA)
        texto(s, x + 0.3, 4.65, ancho - 0.6, 0.5, nota, tam=13, c=GRIS_CLARO if oscuro else GRIS)
        if i < 3:
            flecha = forma(s, MSO_SHAPE.CHEVRON, x + ancho + 0.07, 3.5, 0.2, 0.4, AMBAR)
            flecha.rotation = 0
    texto(s, 0.6, 5.85, 12.1, 0.8, [[("41 claves de texto por estación, coma decimal y 23 productos: ", {"c": GRIS}),
                                     ("bronze lo guarda todo tal cual y silver lo tipa y valida.",
                                      {"negrita": True})]], tam=16)
    s.notes_slide.notes_text_frame.text = (
        "La fuente es el histórico diario del MITECO: un JSON por día con 41 claves de texto por estación. Bronze "
        "guarda cada estación como MAP<STRING,STRING> con las claves originales, así absorbe productos nuevos. Silver "
        "pasa a formato largo, unos 43.100 precios válidos al día; lo inválido va a cuarentena con su motivo. Gold es "
        "un modelo en estrella: 344.762 filas en la fact, con clave única.")

    # ================================================================ 4. Arquitectura
    s = prs.slides.add_slide(vacio)
    fondo(s, BLANCO)
    titulo(s, 4, "Un job, tres tareas, todo serverless")
    imagen(s, DOCS / "arquitectura.png", 0.6, 1.6, 12.1, 5.2)
    s.notes_slide.notes_text_frame.text = (
        "Free Edition restringe la salida a Internet, así que el colector corre en local y sube los ficheros al "
        "Volume. Un Lakeflow Job encadena tres notebooks: auditoría + bronze + silver, gold con MERGE y SCD2, y marts "
        "con validaciones. Todo vive en Unity Catalog como tablas managed con tags y comentarios.")

    # ================================================================ 5. Bloques DP-750
    s = prs.slides.add_slide(vacio)
    fondo(s, BLANCO)
    titulo(s, 5, "Siete bloques del temario, funcionando")
    bloques = [("A", "Unity Catalog", "catálogo, Volume, managed"),
               ("B", "Gobierno", "tags, comentarios, row filter"),
               ("C", "Ingesta", "auditoría con sha256"),
               ("D", "Delta", "MERGE, SCD2, time travel"),
               ("E", "Calidad", "reglas y cuarentena"),
               ("F", "Orquestación", "Lakeflow Job"),
               ("H", "CI", "GitHub Actions")]
    for i, (letra, nombre, desc) in enumerate(bloques):
        col, fila = i % 2, i // 2
        x, y = 0.6 + col * 3.35, 1.75 + fila * 1.22
        insignia(s, x, y, 0.62, letra, relleno=NOCHE, c=AMBAR, tam=18)
        texto(s, x + 0.8, y + 0.0, 2.45, 0.35, nombre, tam=17, negrita=True)
        texto(s, x + 0.8, y + 0.36, 2.45, 0.35, desc, tam=13, c=GRIS)
    # Etiqueta encima de cada captura (sin taparla), alineada con su borde izquierdo
    etiqueta(s, 7.55, 1.6, "A · Catálogo fuelwatch")
    _, alto_a = imagen(s, EVID / "A_01_catalog_explorer.png", 7.55, 2.04, 5.2, 2.05, centrar=False)
    y_b = 2.04 + alto_a + 0.3
    etiqueta(s, 7.55, y_b, "B · Tags y comentarios")
    imagen(s, EVID / "B_01_tags_y_comentarios.png", 7.55, y_b + 0.44, 5.2, 2.05, centrar=False)
    s.notes_slide.notes_text_frame.text = (
        "A: catálogo fuelwatch con sus esquemas, Volume y tablas managed. B: tags capa, dominio, fuente y licencia y "
        "comentarios en gold; el script de seguridad tiene GRANT mínimos y row filter por CCAA. C: cada fichero se "
        "audita con sha256, nombre, fecha y volumen. D: SCD2 y upsert idempotente con marca de agua por ingest_ts. "
        "E: reglas como datos y cuarentena con motivo. F: el job. H: CI con ruff, pytest y tests de Spark. El bloque "
        "G queda como mejora.")

    # ================================================================ 6. Demostracion
    s = prs.slides.add_slide(vacio)
    fondo(s, BLANCO)
    titulo(s, 6, "Cada cifra cuadra: 8 de 8 días reconciliados")
    celdas = [(EVID / "F_01_job_dag.png", "F · Job en verde: 1m 16s → 40s → 1m 44s"),
              (EVID / "C_01_reconciliacion_v01.png", "C · V01 reconciliación exacta"),
              (EVID / "D_02_correcciones_v10.png", "D · V10 2 correcciones aplicadas"),
              (EVID / "E_01_cuarentena_v07.png", "E · V07 cuarentena con motivo")]
    for i, (ruta, txt) in enumerate(celdas):
        col, fila = i % 2, i // 2
        x, y = 0.6 + col * 6.2, 1.7 + fila * 2.6
        forma(s, MSO_SHAPE.ROUNDED_RECTANGLE, x, y, 5.95, 2.35, TARJETA, radio=0.06)
        imagen(s, ruta, x + 0.2, y + 0.55, 5.55, 1.65)
        etiqueta(s, x + 0.2, y + 0.13, txt, relleno=BLANCO, c=TINTA)
    s.notes_slide.notes_text_frame.text = (
        "El job termina en SUCCESS en unos 3 minutos y medio. V01 cuadra en los 8 días: candidatos = válidos + "
        "cuarentena y válidos = fact. La Carga 2 es idempotente: el MERGE no inserta nada, solo aplica las 2 "
        "correcciones del 22-nov (estaciones 5229 y 11428), el reenvío del 21 no cambia la fact y la copia exacta del "
        "20 se rechaza sin parar el job. En cuarentena solo queda una estación con AdBlue a 3,413 €/l.")

    # ================================================================ 7. Resultado efecto lunes
    s = prs.slides.add_slide(vacio)
    fondo(s, BLANCO)
    titulo(s, 7, "Sorpresa: el lunes fue el día más caro")
    datos = CategoryChartData(number_format="0.00")
    datos.categories = DIAS
    datos.add_series("Gasóleo A", GASOLEO_A)
    datos.add_series("Gasolina 95 E5", GASOLINA_95)
    marco = s.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, Inches(0.5), Inches(1.55), Inches(8.0), Inches(4.85),
                               datos)
    graf = marco.chart
    graf.has_legend = True
    graf.legend.position = XL_LEGEND_POSITION.TOP
    graf.legend.include_in_layout = False
    graf.legend.font.size = Pt(13)
    graf.legend.font.color.rgb = color(TINTA)
    graf.font.name = FUENTE
    plot = graf.plots[0]
    plot.gap_width = 55
    plot.overlap = -8
    for serie, c in zip(plot.series, (PETROLEO, AMBAR), strict=True):
        serie.format.fill.solid()
        serie.format.fill.fore_color.rgb = color(c)
        serie.invert_if_negative = False
    plot.has_data_labels = True
    etq = plot.data_labels
    etq.number_format = "0.0"
    etq.number_format_is_linked = False
    etq.position = XL_LABEL_POSITION.OUTSIDE_END
    etq.font.size = Pt(10)
    etq.font.color.rgb = color(GRIS)
    eje_y = graf.value_axis
    eje_y.has_major_gridlines = True
    eje_y.major_gridlines.format.line.color.rgb = color("E6E9EC")
    eje_y.format.line.fill.background()
    eje_y.tick_labels.font.size = Pt(11)
    eje_y.tick_labels.font.color.rgb = color(GRIS)
    eje_y.tick_labels.number_format = '0.0"%"'
    eje_y.tick_labels.number_format_is_linked = False
    eje_x = graf.category_axis
    eje_x.tick_labels.font.size = Pt(13)
    eje_x.tick_labels.font.color.rgb = color(TINTA)
    eje_x.format.line.color.rgb = color(GRIS_CLARO)
    from pptx.enum.chart import XL_TICK_LABEL_POSITION

    eje_x.tick_label_position = XL_TICK_LABEL_POSITION.LOW
    texto(s, 0.6, 6.6, 8, 0.3, "Desviación media sobre la media semanal de cada estación (%) · semana ISO 16–22 nov",
          tam=11, c=GRIS)

    for i, (cifra, c, que) in enumerate([("−2,37", PETROLEO, "puntos de lunes a domingo\nen Gasóleo A"),
                                         ("−3,42", "C98410", "puntos de lunes a domingo\nen Gasolina 95 E5")]):
        y = 1.75 + i * 1.75
        texto(s, 8.95, y, 3.9, 0.85, cifra, tam=48, negrita=True, c=c)
        texto(s, 8.95, y + 0.9, 3.9, 0.7, que, tam=14, c=GRIS, espacio=0)
    forma(s, MSO_SHAPE.ROUNDED_RECTANGLE, 8.85, 5.35, 4.0, 1.35, TARJETA, radio=0.1)
    texto(s, 9.1, 5.5, 3.55, 1.1, [[("No hay lunes barato: ", {"negrita": True}),
                                    ("hay una bajada continua. Una semana no basta para separar tendencia y "
                                     "patrón semanal.", {})]], tam=13, c=TINTA)
    s.notes_slide.notes_text_frame.text = (
        "Resultado real de la única semana ISO completa, del 16 al 22 de noviembre. El lunes es el día con mayor "
        "desviación positiva: +1,18 % en Gasóleo A y +1,78 % en Gasolina 95 E5. El domingo es el más barato. No es "
        "el efecto lunes clásico sino una tendencia bajista durante toda la semana: 2,37 puntos en Gasóleo A y 3,42 "
        "en Gasolina 95 E5. Con una sola semana no puedo separar tendencia de estacionalidad: hacen falta varias "
        "semanas.")

    # ================================================================ 8. Conclusiones
    s = prs.slides.add_slide(vacio)
    fondo(s, NOCHE)
    titulo(s, 8, "Lo que demuestra y lo que viene", oscuro=True)
    texto(s, 0.6, 1.75, 5.8, 0.4, "LO QUE DEMUESTRA", tam=13, negrita=True, c=AMBAR)
    hechos = [("100 %", "de los días reconciliados, sin claves duplicadas"),
              ("0", "inserciones al relanzar: MERGE idempotente"),
              ("11.610", "versiones SCD2 para 11.590 estaciones, sin solapes")]
    for i, (cifra, txt) in enumerate(hechos):
        y = 2.3 + i * 1.3
        texto(s, 0.6, y, 2.1, 0.8, cifra, tam=34, negrita=True, c=BLANCO, ancla=MSO_ANCHOR.MIDDLE)
        texto(s, 2.8, y, 3.6, 0.8, txt, tam=15, c="DCE6EE", ancla=MSO_ANCHOR.MIDDLE)
    texto(s, 7.1, 1.75, 5.6, 0.4, "LO QUE VIENE", tam=13, negrita=True, c=AMBAR)
    proximos = [("Más semanas", "5+ semanas ISO para confirmar o descartar el efecto"),
                ("Bloque G", "CLUSTER BY + OPTIMIZE medido con Query Profile"),
                ("Segunda identidad", "row filter por CCAA con dos usuarios reales")]
    for i, (cab, txt) in enumerate(proximos):
        y = 2.3 + i * 1.3
        insignia(s, 7.1, y + 0.08, 0.64, str(i + 1))
        texto(s, 7.95, y + 0.02, 4.8, 0.4, cab, tam=18, negrita=True, c=BLANCO)
        texto(s, 7.95, y + 0.42, 4.8, 0.4, txt, tam=14, c=GRIS_CLARO)
    texto(s, 0.6, 6.15, 12.1, 0.5, "El efecto lunes no se confirma… todavía.", tam=20, cursiva=True, c=AMBAR)
    s.notes_slide.notes_text_frame.text = (
        "El lakehouse funciona de extremo a extremo en Free Edition, con reconciliación exacta, MERGE idempotente y "
        "SCD2 íntegro. Con una semana, el efecto lunes no se confirma. Siguientes pasos: ampliar la ventana a 5 o más "
        "semanas con el colector programado, medir el bloque G con Query Profile y demostrar el row filter con una "
        "segunda identidad. También queda pendiente que bronze identifique los ficheros por sha256 para volver a "
        "cargar el snapshot inyectado del 23-nov.")

    prs.save(salida)
