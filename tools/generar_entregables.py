"""Genera los entregables de documentacion de FuelWatch ES a partir de resultados YA medidos en Databricks.

Salidas:
  docs/arquitectura.png
  docs/evidencias/N_02_grafico_efecto_lunes.png
  docs/proyecto.pdf
  presentation/dp750-fuelwatch.pptx

Uso (dependencias solo de documentacion, no del proyecto):
  pip install matplotlib python-pptx reportlab
  python tools/generar_entregables.py

Todas las cifras de este fichero salen de las consultas V01..V11 ejecutadas en Databricks Free Edition
el 03-dic-2026 (capturas en docs/evidencias/). No se calcula ni se estima nada aqui.
"""

from __future__ import annotations

from pathlib import Path

from generar_presentacion import generar_presentacion

RAIZ = Path(__file__).resolve().parents[1]
DOCS = RAIZ / "docs"
EVID = DOCS / "evidencias"
PRES = RAIZ / "presentation"

AZUL = "#257de0"     # slot 1 de la paleta categorica de referencia
NARANJA = "#f47230"  # slot 2
TEXTO = "#191919"
TEXTO_2 = "#666666"
REJILLA = "#e3e3e3"

# --------------------------------------------------------------------------------------------------------------
# Resultados reales (V01, V11)
# --------------------------------------------------------------------------------------------------------------
V01 = [  # fecha, bronze, candidatos, validos, rechazados, fact
    ("2026-11-16", 11539, 43065, 43064, 1, 43064),
    ("2026-11-17", 11545, 43080, 43079, 1, 43079),
    ("2026-11-18", 11538, 43071, 43070, 1, 43070),
    ("2026-11-19", 11539, 43080, 43079, 1, 43079),
    ("2026-11-20", 11546, 43097, 43096, 1, 43096),
    ("2026-11-21", 23098, 43130, 43129, 1, 43129),
    ("2026-11-22", 11549, 43122, 43121, 1, 43121),
    ("2026-11-23", 11555, 43125, 43124, 1, 43124),
]
DIAS = ["Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo"]
V11 = {
    "Gasóleo A (6.603 estaciones)": [1.1791, 0.9655, 0.5203, 0.0471, -0.5634, -0.9577, -1.1910],
    "Gasolina 95 E5 (6.565 estaciones)": [1.7755, 1.2838, 0.7089, 0.0032, -0.8528, -1.2692, -1.6494],
}

CAPTURAS = [
    ("A_01_catalog_explorer.png", "A · Catálogo fuelwatch en Unity Catalog con sus esquemas (propietario ocultado)."),
    ("B_01_tags_y_comentarios.png", "B · fct_precio_diario: tabla managed Delta, comentarios de columna y tags "
                                    "capa, dominio, fuente y licencia."),
    ("C_01_reconciliacion_v01.png", "C · V01: reconciliación bronze → silver/cuarentena → gold; "
                                    "cuadra en las 8 fechas."),
    ("C_02_auditoria_ficheros_v09.png", "C · V09: auditoría de los 12 ficheros (11 aceptados, 1 duplicado exacto "
                                        "rechazado sin bloquear)."),
    ("D_01_history_merge_v03.png", "D · V03: DESCRIBE HISTORY; v12 = MERGE de la Carga 2 "
                                   "(0 insertadas, 2 actualizadas)."),
    ("D_02_correcciones_v10.png", "D · V10: las 2 correcciones del 22-nov aplicadas (n_correcciones = 1)."),
    ("E_01_cuarentena_v07.png", "E · V07: cuarentena con motivo (1 fila/día, AdBlue fuera de rango)."),
    ("F_01_job_dag.png", "F · Lakeflow Job en SUCCESS: t1 1m 16s → t2 40s → t3 1m 44s (serverless)."),
    ("N_01_efecto_lunes_v11.png", "Negocio · V11: desviación media por día de la semana (semana ISO 16–22 nov)."),
    ("N_02_grafico_efecto_lunes.png", "Negocio · Gráfico de V11: Gasóleo A y Gasolina 95 E5, lunes a domingo."),
]


def fmt(n: float, dec: int = 0) -> str:
    """Formato numerico espanol: 43.064 / 1,1791."""
    s = f"{n:,.{dec}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


# --------------------------------------------------------------------------------------------------------------
# 1. Graficos
# --------------------------------------------------------------------------------------------------------------
def grafico_arquitectura(salida: Path) -> None:
    import matplotlib.pyplot as plt
    from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

    fig, ax = plt.subplots(figsize=(16, 9), dpi=150)
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 56)
    ax.axis("off")
    fig.patch.set_facecolor("white")

    def caja(x, y, w, h, titulo, cuerpo="", color="#f4f6f8", borde="#9aa5b1", tam=12):
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.25,rounding_size=0.8",
                                    fc=color, ec=borde, lw=1.4))
        ax.text(x + w / 2, y + h - 1.4, titulo, ha="center", va="top", fontsize=tam, weight="bold", color=TEXTO)
        if cuerpo:
            ax.text(x + w / 2, y + h - 4.0, cuerpo, ha="center", va="top", fontsize=9, color="#333333",
                    linespacing=1.45)

    def flecha(x0, y0, x1, y1, texto="", dx=0.0, dy=0.8):
        ax.add_patch(FancyArrowPatch((x0, y0), (x1, y1), arrowstyle="-|>", mutation_scale=16, lw=1.6,
                                     color="#52606d"))
        if texto:
            ax.text((x0 + x1) / 2 + dx, (y0 + y1) / 2 + dy, texto, ha="center", fontsize=8.5, color=TEXTO_2,
                    style="italic")

    ax.text(50, 55, "FuelWatch ES · Arquitectura del lakehouse (Databricks Free Edition, serverless)",
            ha="center", va="top", fontsize=17, weight="bold", color=TEXTO)

    # Origen y colector (fuera de Databricks)
    ax.text(10.5, 50.5, "FUERA DE DATABRICKS", ha="center", fontsize=9, color=TEXTO_2, weight="bold")
    caja(2, 40, 17, 9, "API MITECO", "EstacionesTerrestresHist/{fecha}\n~11.550 estaciones/día", color="#fff4e5",
         borde="#f2a600")
    caja(2, 26.5, 17, 10, "collector.py (PC local)", "reintentos + host alternativo\nvalida JSON y Resultado\n"
         "guarda los bytes tal cual", color="#fff4e5", borde="#f2a600")
    caja(2, 14, 17, 9, "inject_faults.py", "Carga 2: duplicados, reenvío,\ncorrecciones, drift, SCD2", color="#fff4e5",
         borde="#f2a600")
    caja(2, 3.5, 17, 7.5, "GitHub Actions (CI)", "ruff · pytest\ntests Spark (Java 17)", color="#eef2f7")
    flecha(10.5, 40, 10.5, 36.8, "HTTPS", dx=3)
    flecha(10.5, 26.5, 10.5, 23.3)

    # Volume landing
    caja(23, 14, 17, 35, "Volume landing", "/Volumes/fuelwatch/landing/\nficheros/\n\ninbox/\n(subida por la UI)\n\n"
         "aceptados/fecha=…/\nrechazados/fecha=…/\n\nref/ccaa.csv", color="#e8f1fc", borde=AZUL)
    flecha(19.3, 31.5, 22.7, 31.5, "Upload", dy=0.9)
    flecha(19.3, 18.5, 22.7, 22.5)

    # Lakeflow Job
    ax.add_patch(FancyBboxPatch((44, 33), 54, 17, boxstyle="round,pad=0.3,rounding_size=1", fc="#f7f9fb",
                                ec="#52606d", lw=1.6, ls="--"))
    ax.text(71, 49.2, "Lakeflow Job job_fuelwatch_daily · 3 tareas serverless en serie", ha="center", va="top",
            fontsize=11.5, weight="bold", color=TEXTO)
    caja(45.5, 34.5, 15.5, 11.5, "t1_bronze_silver", "auditoría T1 (sha256,\nvolumen, duplicados)\n"
         "bronze + silver\n+ cuarentena", color="white", borde=AZUL, tam=11)
    caja(63.3, 34.5, 15.5, 11.5, "t2_gold_merge", "dims + SCD2\nMERGE de la fact\nmarca de agua\npor ingest_ts",
         color="white", borde=AZUL, tam=11)
    caja(81.1, 34.5, 15.5, 11.5, "t3_marts_validacion", "marts\npost-chequeos\ntags y comentarios\nV01–V11",
         color="white", borde=AZUL, tam=11)
    flecha(61.1, 40.2, 63.1, 40.2)
    flecha(78.9, 40.2, 80.9, 40.2)
    flecha(40.3, 38, 45.2, 38)

    # Capas medallion
    caja(44, 12, 15, 17, "Bronze", "brz_precios_raw\nestación como\nMAP<STRING,STRING>\n(claves originales,\n"
         "absorbe el drift)", color="#f3ece4", borde="#a0754b")
    caja(61.5, 12, 15.5, 17, "Silver", "slv_precios\nslv_estaciones\n(attr_hash)\n\n"
         "ops.qr_precios_\nrechazados (motivo)",
         color="#eceff3", borde="#7b8794")
    caja(79.5, 12, 18.5, 17, "Gold (estrella)", "dim_estacion (SCD2+SCD1)\ndim_producto · dim_fecha\ndim_geografia\n"
         "fct_precio_diario (MERGE)\nmart_precio_diario_ccaa\nmart_efecto_lunes\nmart_ranking_rotulos",
         color="#fdf6dc", borde="#c9a227")
    flecha(53.2, 34.4, 51.5, 29.3)
    flecha(54.5, 34.4, 67.5, 29.3)
    flecha(71, 34.4, 86, 29.3)
    flecha(88.8, 34.4, 91, 29.3)
    flecha(59.2, 20.5, 61.3, 20.5)
    flecha(77.2, 20.5, 79.3, 20.5)

    # Gobierno
    ax.add_patch(FancyBboxPatch((23, 2.5), 75, 7.5, boxstyle="round,pad=0.25,rounding_size=0.8", fc="#eef6ee",
                                ec="#008a17", lw=1.4))
    ax.text(60.5, 8.6, "Unity Catalog · catálogo fuelwatch (todo managed)", ha="center", va="top", fontsize=11.5,
            weight="bold", color=TEXTO)
    ax.text(60.5, 6.6, "tags capa/dominio/fuente/licencia · COMMENT en tablas y columnas · GRANT mínimos y row filter "
            "por CCAA (sql/03)\nops.auditoria_ficheros · ops.dq_metricas · ops.control_cargas · linaje",
            ha="center", va="top", fontsize=9.5, color="#333333")

    fig.savefig(salida, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def grafico_efecto_lunes(salida: Path) -> None:
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(12, 6.2), dpi=150)
    series = list(V11.items())
    ancho = 0.38
    xs = range(len(DIAS))
    for i, ((nombre, valores), color) in enumerate(zip(series, (AZUL, NARANJA), strict=True)):
        pos = [x + (i - 0.5) * (ancho + 0.03) for x in xs]
        ax.bar(pos, valores, width=ancho, color=color, label=nombre, zorder=3)
        for x, v in zip(pos, valores, strict=True):
            ax.text(x, v + (0.06 if v >= 0 else -0.06), fmt(v, 2), ha="center", va="bottom" if v >= 0 else "top",
                    fontsize=8.5, color=TEXTO)
    ax.axhline(0, color="#52606d", lw=1, zorder=4)
    ax.set_xticks(list(xs), DIAS, fontsize=11, color=TEXTO)
    ax.set_ylabel("Desviación media sobre la media semanal (%)", fontsize=10.5, color=TEXTO_2)
    ax.yaxis.grid(True, color=REJILLA, zorder=0)
    ax.set_axisbelow(True)
    for lado in ("top", "right", "left"):
        ax.spines[lado].set_visible(False)
    ax.spines["bottom"].set_color("#c4c4c4")
    ax.tick_params(axis="y", colors=TEXTO_2, length=0)
    ax.set_ylim(-2.1, 2.2)
    ax.yaxis.set_major_formatter(lambda v, _: fmt(v, 1))
    ax.legend(frameon=False, fontsize=10.5, loc="upper right")
    ax.set_title("Efecto lunes · semana ISO completa 16–22 nov 2026 (V11, mart_efecto_lunes)", fontsize=13.5,
                 weight="bold", color=TEXTO, loc="left", pad=14)
    fig.text(0.01, 0.005, "Desviación = (precio − media de la semana de esa estación) / media × 100. Solo "
             "estación×producto con 7 observaciones y rótulos con ≥ 50 estaciones.", fontsize=8.5, color=TEXTO_2)
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(salida, facecolor="white")
    plt.close(fig)


# --------------------------------------------------------------------------------------------------------------
# 2. Textos compartidos
# --------------------------------------------------------------------------------------------------------------
BLOQUES = [
    ("A", "Entorno y Unity Catalog", "Catálogo fuelwatch, 7 esquemas (5 propios + default + information_schema), "
     "Volume landing.ficheros, tablas managed, serverless", "A_01"),
    ("B", "Gobierno y seguridad", "Tags y COMMENT en gold; sql/03_seguridad.sql con GRANT mínimos y row filter por "
     "CCAA (una sola identidad en Free Edition)", "B_01"),
    ("C", "Ingesta y auditoría", "collector.py + auditoría T1 (sha256, nombre, fecha, volumen, duplicados) y "
     "reconciliación por fecha", "C_01, C_02"),
    ("D", "Delta y MERGE", "MERGE SCD2 en dim_estacion, upsert idempotente de la fact con marca de agua ingest_ts, "
     "DESCRIBE HISTORY y time travel", "D_01, D_02"),
    ("E", "Calidad de datos", "Reglas drop/warn como datos, cuarentena con motivo, métricas en ops.dq_metricas",
     "E_01"),
    ("F", "Orquestación", "Lakeflow Job de 3 tareas serverless con chequeos críticos que hacen fallar la tarea",
     "F_01"),
    ("H", "CI y reproducibilidad", "GitHub Actions: ruff, 38 tests unitarios y tests de Spark con Java 17; "
     "notebooks sincronizados con src/ por test", "ci.yml"),
]

PROBLEMAS = [
    ("HTTP 503 desde Databricks y en el host antiguo",
     "El proxy de salida de Free Edition y sedeaplicaciones.minetur.gob.es devolvieron HTTP 503. La descarga se hace "
     "en local con collector.py contra energia.serviciosmin.gob.es (el otro host queda como alternativa) y los "
     "ficheros se suben al Volume desde la web."),
    ("La UI del Volume no sube carpetas",
     "T1 acepta ficheros sueltos en inbox/ y saca la fecha del nombre (estaciones_AAAAMMDD.json); después los mueve "
     "a aceptados/fecha=AAAA-MM-DD/."),
    ("IDCCAA no usa la numeración del INE",
     "07 = Castilla-La Mancha y 08 = Castilla y León (MITECO). data/ref/ccaa.csv sigue la numeración del MITECO, "
     "contrastada con Listados/ComunidadesAutonomas/."),
    ("Reenvío y correcciones",
     "El reenvío del 21-nov entra en bronze (23.098 filas ese día) y la deduplicación de silver deja una fila por "
     "clave: la fact no cambia. La corrección del 22-nov gana por prioridad y actualiza 2 filas (n_correcciones = 1)."),
    ("Snapshot inyectado del 23-nov no llegó a bronze",
     "El snapshot original del 23-nov ya se había cargado y el inyectado tiene el mismo nombre. T1 lo aceptó "
     "(11.558 estaciones, otro sha256), pero el incremental de bronze compara por ruta fecha=/fichero y lo saltó. "
     "Por eso V07 no muestra los precios corruptos inyectados, V08 no muestra el producto nuevo y no aparece el "
     "cambio de rótulo forzado. Arreglo: identificar los ficheros de bronze por sha256 en vez de por ruta."),
    ("Un precio real fuera de rango",
     "Una estación publica AdBlue a 3,413 €/l los 8 días (p99,9 de AdBlue = 2,180). Se mantiene el rango 0,30–3,00 y "
     "la fila va a cuarentena: es la única fila rechazada por día."),
]

CONCLUSIONES = [
    "El lakehouse funciona de extremo a extremo en Databricks Free Edition: 8 días, ~11.550 estaciones/día y "
    "344.762 filas en gold, con reconciliación exacta en todas las fechas y clave única (V01, V02).",
    "La Carga 2 es idempotente: el MERGE no inserta nada nuevo, aplica solo las 2 correcciones y la copia exacta se "
    "rechaza sin parar el job (V03, V09, V10).",
    "SCD2 íntegro: 11.610 versiones para 11.590 estaciones, 0 estaciones sin versión vigente y 0 solapes. Los 20 "
    "cambios cerrados son reales del MITECO (V06).",
    "Negocio: en la única semana ISO completa (16–22 nov) no hay un lunes barato. Hay una bajada continua de lunes "
    "a domingo: 2,37 puntos en Gasóleo A y 3,42 en Gasolina 95 E5. Con una sola semana no se puede separar "
    "tendencia de patrón semanal.",
]

MEJORAS = [
    "Ampliar la ventana a 5 o más semanas ISO con el colector programado (GitHub Actions) para medir el efecto "
    "lunes con varias semanas y controlar la tendencia.",
    "Bronze idempotente por sha256 y repetir la Carga 2 para demostrar cuarentena, schema drift y SCD2 forzado.",
    "Bloque G: tabla baseline frente a CLUSTER BY + OPTIMIZE, medido con Query Profile en el SQL warehouse.",
    "Segunda identidad para demostrar los GRANT y el row filter por CCAA con dos usuarios reales.",
    "Carga 3 (fichero truncado) para provocar el fallo controlado del job y el email de aviso.",
]


# --------------------------------------------------------------------------------------------------------------
# 3. PDF
# --------------------------------------------------------------------------------------------------------------
def _registrar_fuentes() -> tuple[str, str, str]:
    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.ttfonts import TTFont

    candidatos = [
        ("C:/Windows/Fonts/segoeui.ttf", "C:/Windows/Fonts/segoeuib.ttf", "C:/Windows/Fonts/consola.ttf"),
        ("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
         "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf"),
    ]
    for normal, negrita, mono in candidatos:
        if all(Path(p).exists() for p in (normal, negrita, mono)):
            pdfmetrics.registerFont(TTFont("Texto", normal))
            pdfmetrics.registerFont(TTFont("Texto-B", negrita))
            pdfmetrics.registerFont(TTFont("Mono", mono))
            return "Texto", "Texto-B", "Mono"
    return "Helvetica", "Helvetica-Bold", "Courier"


SNIPPET_T1 = """# T1: volumen esperado (quality.volumen_aceptable)
if len(historial) < 3:
    return n >= minimo_sin_historial          # 9.000 sin historial
s = sorted(historial[-7:])                    # mediana de los ultimos 7 aceptados
mediana = s[len(s) // 2] if len(s) % 2 else (s[len(s) // 2 - 1] + s[len(s) // 2]) / 2
return abs(n - mediana) <= tolerancia * mediana   # +-10 %"""

SNIPPET_REGLAS = """REGLAS_DROP = {
  "clave_valida":  "id_estacion IS NOT NULL AND id_estacion <> '' AND fecha IS NOT NULL ...",
  "precio_valido": "precio IS NOT NULL AND precio BETWEEN precio_min AND precio_max"}
REGLAS_WARN = {"coordenadas_en_espana": "coords_validas", "producto_conocido": "es_conocido"}
-- motivo de cuarentena: primera regla que falla
CASE WHEN NOT (clave_valida) THEN 'clave_invalida'
     WHEN precio IS NULL THEN 'precio_no_numerico'
     WHEN NOT (precio BETWEEN precio_min AND precio_max) THEN 'precio_fuera_de_rango' END"""

SNIPPET_SCD2 = """MERGE INTO fuelwatch.gold.dim_estacion AS t
USING (SELECT u.id_estacion AS merge_key, u.* FROM upd_estaciones u
       UNION ALL
       SELECT NULL AS merge_key, u.* FROM upd_estaciones u
       JOIN fuelwatch.gold.dim_estacion d ON d.id_estacion = u.id_estacion AND d.es_actual
       WHERE d.attr_hash <> u.attr_hash) AS s
ON t.id_estacion = s.merge_key AND t.es_actual
WHEN MATCHED AND t.attr_hash <> s.attr_hash THEN UPDATE SET
  t.es_actual = false, t.valido_hasta = date_sub(s.fecha, 1)
WHEN MATCHED AND NOT (t.latitud <=> s.latitud) ... THEN UPDATE SET t.latitud = s.latitud, ...  -- SCD1
WHEN NOT MATCHED THEN INSERT (...) VALUES (..., s.fecha, NULL, true, ...)"""

SNIPPET_FACT = """CREATE OR REPLACE TEMP VIEW upd_precios AS
SELECT * FROM fuelwatch.silver.slv_precios
WHERE ingest_ts > (SELECT coalesce(max(ultimo_ingest_ts), TIMESTAMP'1900-01-01')
                   FROM fuelwatch.ops.control_cargas WHERE proceso = 'fct_precio_diario');

MERGE INTO fuelwatch.gold.fct_precio_diario AS t USING upd_precios AS s
ON t.id_estacion = s.id_estacion AND t.id_producto = s.id_producto AND t.fecha = s.fecha
WHEN MATCHED AND t.precio <> s.precio THEN UPDATE SET
  t.precio = s.precio, t.n_correcciones = t.n_correcciones + 1, t.fichero_origen = s.fichero
WHEN NOT MATCHED THEN INSERT (...) VALUES (..., 0, current_timestamp(), ...)"""

SNIPPET_LUNES = """-- mart_efecto_lunes: semanas ISO con 7 observaciones por estacion x producto
desviacion_pct = (precio - avg(precio) OVER (PARTITION BY id_estacion, id_producto, anio_iso, semana_iso))
                 / avg(...) * 100
-- rotulo vigente ese dia (join point-in-time con la SCD2)
JOIN dim_estacion e ON e.id_estacion = f.id_estacion
 AND f.fecha BETWEEN e.valido_desde AND coalesce(e.valido_hasta, DATE'9999-12-31')"""


def generar_pdf(salida: Path) -> None:
    from reportlab.lib import colors
    from reportlab.lib.enums import TA_CENTER
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle
    from reportlab.lib.units import cm
    from reportlab.platypus import (
        Image,
        KeepTogether,
        PageBreak,
        Paragraph,
        Preformatted,
        SimpleDocTemplate,
        Spacer,
        Table,
        TableStyle,
    )

    normal, negrita, mono = _registrar_fuentes()
    ancho_util = A4[0] - 4 * cm

    st = {
        "p": ParagraphStyle("p", fontName=normal, fontSize=10, leading=14.5, textColor=colors.HexColor(TEXTO),
                            spaceAfter=6),
        "li": ParagraphStyle("li", fontName=normal, fontSize=10, leading=14, leftIndent=12, bulletIndent=2,
                             textColor=colors.HexColor(TEXTO), spaceAfter=3),
        "h1": ParagraphStyle("h1", fontName=negrita, fontSize=16, leading=20, textColor=colors.HexColor("#0b3d6e"),
                             spaceBefore=4, spaceAfter=10),
        "h2": ParagraphStyle("h2", fontName=negrita, fontSize=11.5, leading=15, textColor=colors.HexColor(TEXTO),
                             spaceBefore=8, spaceAfter=4),
        "pie": ParagraphStyle("pie", fontName=normal, fontSize=8.5, leading=11, textColor=colors.HexColor(TEXTO_2),
                              alignment=TA_CENTER, spaceAfter=10),
        "celda": ParagraphStyle("celda", fontName=normal, fontSize=8.8, leading=11.5),
        "celda_b": ParagraphStyle("celda_b", fontName=negrita, fontSize=8.8, leading=11.5, textColor=colors.white),
        "code": ParagraphStyle("code", fontName=mono, fontSize=7.6, leading=9.8, backColor=colors.HexColor("#f4f6f8"),
                               borderPadding=6, leftIndent=6, rightIndent=6, spaceBefore=4, spaceAfter=10),
    }

    def tabla(filas, anchos, cabecera=True):
        datos = [[Paragraph(str(c), st["celda_b"] if (cabecera and i == 0) else st["celda"]) for c in fila]
                 for i, fila in enumerate(filas)]
        t = Table(datos, colWidths=anchos, repeatRows=1 if cabecera else 0)
        estilo = [("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#c4cdd5")),
                  ("VALIGN", (0, 0), (-1, -1), "TOP"),
                  ("TOPPADDING", (0, 0), (-1, -1), 4), ("BOTTOMPADDING", (0, 0), (-1, -1), 4)]
        if cabecera:
            estilo += [("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#0b3d6e"))]
            estilo += [("BACKGROUND", (0, i), (-1, i), colors.HexColor("#f4f6f8")) for i in range(2, len(filas), 2)]
        t.setStyle(TableStyle(estilo))
        return t

    def imagen(ruta: Path, ancho: float, alto_max: float = 11 * cm):
        from PIL import Image as PILImage

        w, h = PILImage.open(ruta).size
        escala = min(ancho / w, alto_max / h)
        return Image(str(ruta), width=w * escala, height=h * escala)

    def viñetas(items):
        return [Paragraph(t, st["li"], bulletText="•") for t in items]

    def pie_pagina(canvas, doc):
        canvas.saveState()
        canvas.setFont(normal, 8)
        canvas.setFillColor(colors.HexColor(TEXTO_2))
        canvas.drawString(2 * cm, 1.2 * cm, "FuelWatch ES · DP-750 · Hugo Alcaide")
        canvas.drawRightString(A4[0] - 2 * cm, 1.2 * cm, f"{doc.page}")
        canvas.restoreState()

    h = []
    # (1) Portada
    h += [Spacer(1, 5 * cm),
          Paragraph("FuelWatch ES", ParagraphStyle("t", fontName=negrita, fontSize=34, leading=40,
                                                   textColor=colors.HexColor("#0b3d6e"))),
          Paragraph("Lakehouse de precios de carburantes en Databricks", ParagraphStyle(
              "st", fontName=normal, fontSize=17, leading=22, textColor=colors.HexColor(TEXTO), spaceAfter=30)),
          Paragraph("Proyecto final DP-750 · Práctica 17", st["h2"]),
          Paragraph("Máster Big Data e Inteligencia Artificial · Tajamar", st["p"]),
          Paragraph("Autor: <b>Hugo Alcaide</b>", st["p"]),
          Paragraph("Diciembre de 2026", st["p"]),
          Spacer(1, 2.5 * cm),
          Paragraph("Ejecutado en Databricks Free Edition (serverless) con los precios oficiales del MITECO del 16 al "
                    "23 de noviembre de 2026.", st["p"]),
          PageBreak()]

    # (2) Objetivo
    h += [Paragraph("1. Objetivo del proyecto", st["h1"]),
          Paragraph("Construir un lakehouse reproducible en Databricks que ingiera a diario el snapshot oficial de "
                    "precios de las ~11.550 gasolineras de España, lo valide, lo historifique y lo publique en un "
                    "modelo en estrella listo para análisis.", st["p"]),
          Paragraph("Pregunta de negocio: <b>¿sigue existiendo el «efecto lunes»?</b> Es decir, ¿son más bajos los "
                    "precios el lunes, día en que se reportan al Boletín Petrolero de la UE? El proyecto lo mide; no "
                    "lo presupone.", st["p"]),
          Paragraph("Objetivos técnicos", st["h2"]),
          *viñetas(["Ingesta auditada e idempotente: cada fichero con sha256, motivo de rechazo y movimiento a "
                    "aceptados/ o rechazados/.",
                    "Calidad explícita: reglas de descarte y aviso, cuarentena con motivo y reconciliación por fecha.",
                    "Historia: SCD2 de estaciones y upsert de precios que admite correcciones tardías.",
                    "Gobierno en Unity Catalog: tablas managed, tags, comentarios, privilegios mínimos y row filter.",
                    "Orquestación en un Lakeflow Job serverless y CI en GitHub Actions."])]

    # (3) Caso de uso y fuentes
    h += [Paragraph("2. Caso de uso y fuentes de datos", st["h1"]),
          Paragraph("Fuente única: API REST pública del Ministerio para la Transición Ecológica (MITECO), sin "
                    "autenticación. Se usa el histórico diario, que devuelve el snapshot completo del país en una "
                    "fecha.", st["p"]),
          Preformatted("GET https://energia.serviciosmin.gob.es/ServiciosRestCarburantes/PreciosCarburantes/\n"
                       "    EstacionesTerrestresHist/{dd-mm-aaaa}", st["code"]),
          tabla([["Característica", "Valor comprobado con el fichero real"],
                 ["Volumen", "11.538–11.555 estaciones por día; ~12 MB por fichero JSON"],
                 ["Estructura", "Fecha, ListaEESSPrecio, Nota, ResultadoConsulta = OK"],
                 ["Claves por estación", "41, todas string, con espacios y tildes (Precio Gasoleo A, Rótulo)"],
                 ["Productos", "23 precios; vacío = la estación no vende ese producto"],
                 ["Formato numérico", "Coma decimal (1,559) también en coordenadas"],
                 ["Comunidad autónoma", "IDCCAA con numeración del MITECO (07 = Castilla-La Mancha, 08 = Castilla y "
                                        "León)"],
                 ["Ventana cargada", "16 → 23 de noviembre de 2026 (8 días) + ficheros inyectados de la Carga 2"]],
                [4 * cm, ancho_util - 4 * cm]),
          PageBreak()]

    # (4) Arquitectura
    h += [Paragraph("3. Diagrama de arquitectura", st["h1"]),
          imagen(DOCS / "arquitectura.png", ancho_util, 10 * cm),
          Paragraph("Figura 1. Arquitectura de FuelWatch ES.", st["pie"]),
          *viñetas(["<b>Colector externo</b>: Free Edition restringe la salida a Internet; la descarga se hace en "
                    "local y se sube al Volume.",
                    "<b>Notebooks autocontenidos</b> encadenados en un Lakeflow Job (sin Declarative Pipelines ni "
                    "Bundles). La lógica viene de src/fuelwatch/, probada con tests, y un test impide que se "
                    "desincronice.",
                    "<b>Todo managed</b> en Unity Catalog bajo el catálogo fuelwatch."])]

    # (5) Modelo
    h += [PageBreak(), Paragraph("4. Modelo y estructura de los datos", st["h1"]),
          Paragraph("Arquitectura medallion y modelo dimensional en estrella en gold.", st["p"]),
          tabla([["Capa", "Tablas", "Detalle"],
                 ["Bronze", "brz_precios_raw", "Una fila por estación y fichero. La estación se guarda como "
                  "MAP<STRING,STRING> con las claves originales (absorbe el schema drift) + fichero, "
                  "fichero_mod_ts, tipo_fichero, ingest_ts."],
                 ["Silver", "slv_precios, slv_estaciones, ops.qr_precios_rechazados",
                  "Formato largo estación × producto × día con precio DECIMAL(6,3). Deduplicación: gana la "
                  "corrección y después el ingest_ts más reciente. attr_hash para la SCD2."],
                 ["Gold", "dim_estacion, dim_producto, dim_geografia, dim_fecha, fct_precio_diario",
                  "Estrella. Fact con grano estación × producto × día, CLUSTER BY (fecha, id_producto) e id_ccaa "
                  "desnormalizado para el row filter."],
                 ["Marts", "mart_precio_diario_ccaa, mart_efecto_lunes, mart_ranking_rotulos",
                  "Agregados para el análisis de negocio."],
                 ["Ops", "auditoria_ficheros, control_cargas, dq_metricas, ref_ccaa, acl_ccaa",
                  "Trazabilidad, marcas de agua y métricas de calidad."]],
                [2.1 * cm, 5.2 * cm, ancho_util - 7.3 * cm]),
          Paragraph("SCD2 en dim_estacion", st["h2"]),
          Paragraph("Tipo 2 sobre rótulo, dirección, horario, margen, tipo de venta y remisión (attr_hash). Tipo 1 "
                    "sobre coordenadas y código postal. Se procesa una MERGE por fecha en orden ascendente. "
                    "Resultado real (V06): 11.610 versiones para 11.590 estaciones, 0 estaciones sin versión vigente "
                    "y 0 solapes.", st["p"]),
          PageBreak()]

    # (6) Bloques
    h += [Paragraph("5. Bloques DP-750 implementados", st["h1"]),
          tabla([["Bloque", "Tema", "Implementación", "Evidencia"]] + [list(b) for b in BLOQUES],
                [1.4 * cm, 3.2 * cm, ancho_util - 7.2 * cm, 2.6 * cm]),
          Spacer(1, 6),
          Paragraph("<b>No implementado en esta entrega</b>: Bloque G (experimento de optimización con Query "
                    "Profile). Queda descrito como mejora futura.", st["p"])]

    # (7) Codigo
    h += [Paragraph("6. Fragmentos de código y consultas clave", st["h1"]),
          Paragraph("Reglas de calidad como datos (src/fuelwatch/quality.py, copiadas en el notebook 01)", st["h2"]),
          Preformatted(SNIPPET_REGLAS, st["code"]),
          Paragraph("Volumen esperado de un snapshot (auditoría T1)", st["h2"]),
          Preformatted(SNIPPET_T1, st["code"]),
          KeepTogether([Paragraph("SCD2 con MERGE (notebook 02)", st["h2"]), Preformatted(SNIPPET_SCD2, st["code"])]),
          KeepTogether([Paragraph("Upsert de la fact con marca de agua por ingest_ts", st["h2"]),
                        Preformatted(SNIPPET_FACT, st["code"])]),
          KeepTogether([Paragraph("Efecto lunes (notebook 03, resumido)", st["h2"]),
                        Preformatted(SNIPPET_LUNES, st["code"])])]

    # (8) Calidad, seguridad, automatizacion
    h += [PageBreak(), Paragraph("7. Calidad, seguridad y automatización", st["h1"]),
          Paragraph("Reglas de calidad", st["h2"]),
          tabla([["Regla", "Dónde", "Acción"],
                 ["clave_valida, precio_valido (rango por producto)", "silver", "descarte + cuarentena con motivo"],
                 ["coordenadas_en_espana, producto_conocido", "silver", "aviso (métrica en dq_metricas)"],
                 ["volumen_esperado (±10 % de la mediana de 7 días)", "T1", "fichero rechazado + tarea fallida"],
                 ["correccion_acotada (≤ 1 % de estaciones)", "T1", "fichero rechazado + tarea fallida"],
                 ["duplicado_exacto (sha256 ya aceptado)", "T1", "rechazado sin bloquear"],
                 ["candidatos = válidos + cuarentena, unicidad, claves no nulas", "T3/notebook 01", "chequeo crítico"],
                 ["1 versión vigente por estación, sin solapes SCD2", "notebook 03", "chequeo crítico"]],
                [7.3 * cm, 2.8 * cm, ancho_util - 10.1 * cm]),
          Paragraph("Resultado real: 8 filas en cuarentena en toda la ventana (1 por día, AdBlue "
                    "precio_fuera_de_rango, V07).", st["p"]),
          Paragraph("Seguridad y gobierno", st["h2"]),
          *viñetas(["Tags capa, dominio, fuente y licencia y COMMENT en tablas y columnas de gold (captura B_01).",
                    "sql/03_seguridad.sql: GRANT mínimos (USE CATALOG, USE SCHEMA, SELECT sobre gold) y row filter "
                    "rf_ccaa basado en la tabla de mapeo ops.acl_ccaa (current_user → CCAA).",
                    "<b>Limitación documentada</b>: el workspace de Free Edition se ha usado con una sola identidad. "
                    "El script está preparado, pero la demostración con dos usuarios (conteos distintos y permiso "
                    "denegado en bronze) queda pendiente.",
                    "Sin secretos en el repositorio: ni tokens, ni host del workspace, ni emails (ocultados también "
                    "en las capturas)."]),
          Paragraph("Automatización", st["h2"]),
          *viñetas(["Lakeflow Job job_fuelwatch_daily, 3 tareas serverless en serie con parámetros catalog y "
                    "run_id = {{job.run_id}}. Ejecución real: t1 1m 16s → t2 40s → t3 1m 44s, SUCCESS.",
                    "Cada tarea escribe métricas en ops.dq_metricas; un chequeo crítico KO lanza una excepción y "
                    "la tarea falla.",
                    "CI en GitHub Actions: ruff, pytest (38 tests) y tests de Spark con Java 17 en Linux."])]

    # (9) Capturas
    h += [PageBreak(), Paragraph("8. Capturas reales de ejecuciones y resultados", st["h1"]),
          Paragraph("Todas las capturas se tomaron en el workspace de Databricks Free Edition el 3 de diciembre de "
                    "2026, tras ejecutar la Carga 1 y la Carga 2.", st["p"])]
    for i, (fichero, pie) in enumerate(CAPTURAS, start=2):
        h.append(KeepTogether([imagen(EVID / fichero, ancho_util, 9.5 * cm),
                               Paragraph(f"Figura {i}. {pie}", st["pie"])]))
    h += [KeepTogether([Paragraph("Resultados clave", st["h2"]),
          tabla([["Fecha", "Bronze", "Candidatos", "Válidos", "Cuarentena", "Fact"]]
                + [[f, fmt(b), fmt(c), fmt(v), fmt(r), fmt(fa)] for f, b, c, v, r, fa in V01],
                [2.9 * cm] + [(ancho_util - 2.9 * cm) / 5] * 5)]),
          Spacer(1, 6),
          *viñetas(["V02: 344.762 filas = 344.762 claves únicas (id_estacion, id_producto, fecha).",
                    "V03: v1 MERGE de la Carga 1 con 344.762 insertadas; v12 MERGE de la Carga 2 con 0 insertadas y "
                    "2 actualizadas sobre 43.139 filas de origen.",
                    "V04: la versión 1 y la actual coinciden en las 8 fechas; el 22-nov mantiene 43.121 filas y pasa "
                    "de 0 a 2 correcciones.",
                    "V08: 0 productos desconocidos en dim_producto.",
                    "V10: estación 5229 (gasoleo_a, 1,708 €/l) y estación 11428 (gasoleo_a, 1,885 €/l), "
                    "n_correcciones = 1."])]

    # (10) Problemas
    h += [PageBreak(), Paragraph("9. Problemas encontrados y soluciones", st["h1"])]
    for titulo, texto in PROBLEMAS:
        h += [Paragraph(titulo, st["h2"]), Paragraph(texto, st["p"])]

    # (11) Conclusiones
    h += [Paragraph("10. Conclusiones y mejoras futuras", st["h1"]),
          Paragraph("Conclusiones", st["h2"]), *viñetas(CONCLUSIONES),
          KeepTogether(tabla([["Día", "Gasóleo A (%)", "Gasolina 95 E5 (%)"]]
                + [[d, fmt(a, 4), fmt(g, 4)] for d, a, g in zip(DIAS, *V11.values(), strict=True)],
                [4 * cm, 4 * cm, 4 * cm])),
          Paragraph("Mejoras futuras", st["h2"]), *viñetas(MEJORAS)]

    doc = SimpleDocTemplate(str(salida), pagesize=A4, leftMargin=2 * cm, rightMargin=2 * cm, topMargin=2 * cm,
                            bottomMargin=2 * cm, title="FuelWatch ES · Proyecto DP-750", author="Hugo Alcaide")
    doc.build(h, onLaterPages=pie_pagina)


def main() -> None:
    PRES.mkdir(exist_ok=True)
    grafico_arquitectura(DOCS / "arquitectura.png")
    grafico_efecto_lunes(EVID / "N_02_grafico_efecto_lunes.png")
    generar_pdf(DOCS / "proyecto.pdf")
    generar_presentacion(PRES / "dp750-fuelwatch.pptx")
    for p in (DOCS / "arquitectura.png", EVID / "N_02_grafico_efecto_lunes.png", DOCS / "proyecto.pdf",
              PRES / "dp750-fuelwatch.pptx"):
        print(f"{p.relative_to(RAIZ)}  {p.stat().st_size / 1024:.0f} KB")


if __name__ == "__main__":
    main()
