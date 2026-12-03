# CLAUDE.md — FuelWatch ES Lakehouse

Proyecto final DP-750 (Práctica 17, Máster Big Data e IA, Tajamar). Autor: Hugo Alcaide.
**Entrega: miércoles 2 de diciembre de 2026.** Objetivo: Nivel 3 — Avanzado, bloques A–H completos.

FuelWatch ES es un lakehouse en Databricks con los precios oficiales de las ~11.500 gasolineras de España
(API pública del MITECO). Pregunta de negocio: ¿sigue existiendo el «efecto lunes» (precios más bajos el lunes,
día en que se reportan al Boletín Petrolero de la UE)? El proyecto lo mide; no lo presupone.

---

## 0. Cómo trabajar en este repo (léelo en cada sesión)

1. **Construye por fases** (sección 15). Al cerrar cada fase: `ruff check .` y `pytest` en verde, un resumen
   de qué has hecho y qué queda, y **para**. No empieces la fase siguiente sin que Hugo lo confirme.
2. **Código ya verificado: no lo reescribas, extiéndelo.** `src/fuelwatch/parsing.py`, `quality.py`,
   `transform.py`, `tools/inject_faults.py` y `tests/` llegan probados (22 tests unitarios + 2 de Spark).
   Si cambias su comportamiento, actualiza los tests en el mismo commit.
3. **No inventes.** Ni campos de la API, ni sintaxis de Databricks, ni resultados o métricas. Lo que no
   esté verificado lleva `# VERIFICAR:` y una línea en `docs/verificaciones.md` (qué, cómo comprobarlo).
4. **Nada contra Databricks sin permiso explícito**: `databricks bundle deploy/run`, `databricks fs cp`,
   ejecutar SQL o jobs. Prepara el comando exacto y muéstralo; Hugo lo lanza.
5. **Nada destructivo sin confirmación**: `DROP`, `TRUNCATE`, `DELETE`, `CREATE OR REPLACE` sobre tablas con
   datos, borrar ficheros de Volumes. **`VACUUM` está prohibido** en este proyecto (el time travel es evidencia).
6. **Comandos para Hugo: Windows 11 + PowerShell** (`C:\Users\halca\...`, `.\.venv\Scripts\Activate.ps1`).
   El código y la CI corren también en Linux: usa `pathlib`, nunca rutas con `\` en el código.
7. **Idioma**: identificadores en español, snake_case y sin tildes; comentarios y docs en español de España.
8. **Coste 0 €**: nada de servicios de pago ni dependencias que los requieran.

## 1. Reglas no negociables

**Secretos y datos personales**
- Nunca en el repo: tokens, `.databrickscfg`, `.env`, emails, el host del workspace.
- GitHub Secrets: `DATABRICKS_HOST`, `DATABRICKS_TOKEN` (PAT), `NOTIFICATION_EMAIL`.
- El email de avisos entra al bundle por `BUNDLE_VAR_notification_email` (variable de entorno), nunca escrito.
- `ops.acl_ccaa` (emails de usuarios) se rellena a mano en Databricks; jamás en SQL versionado.
- `data/landing/`, `data/inyeccion/` y cualquier JSON > 1 MB van en `.gitignore`. Solo `data/sample/` se versiona.

**Restricciones de Databricks Free Edition (serverless)**
- Solo serverless: sin clusters, sin `spark.sparkContext`, `sc`, `sqlContext`, RDD, Scala ni R.
- Evita `df.cache()`/`persist()` y `CACHE TABLE` en código de Databricks (no soportados o sin efecto en serverless).
- Streaming: solo `trigger(availableNow=True)`. Nada de `processingTime` ni `continuous`.
- Rutas: solo `/Volumes/...`. Nada de DBFS root ni mounts. Para el fichero de origen usa `_metadata.file_path`,
  nunca `input_file_name()`.
- ANSI SQL activo: castea con `try_cast`, nunca `cast`, sobre datos de la API.
- Zona horaria de la sesión: UTC. La fecha de negocio sale de la ruta (`fecha=AAAA-MM-DD`), nunca de `current_date()`.
- Límites: 1 pipeline activo por tipo, máx. 5 tareas de job concurrentes, 1 SQL warehouse 2X-Small,
  salida a Internet restringida (por eso el colector corre fuera), cuota diaria de cómputo.
- Sin Spark UI: la optimización se mide con **Query Profile** (SQL warehouse) o query insights.
- Autenticación de la CLI con **PAT** (el login OAuth puede fallar en Free Edition).
- Bundles: se llaman **Declarative Automation Bundles** desde marzo de 2026. El comando sigue siendo `databricks bundle`.

## 2. Estructura del repositorio

```text
fuelwatch-es-lakehouse/
|-- CLAUDE.md
|-- README.md                       # 7 apartados del enunciado + badge de CI
|-- databricks.yml                  # bundle: variables y targets (dev, demo)
|-- resources/
|   |-- pipeline_fuelwatch.yml      # Lakeflow Spark Declarative Pipeline (bronze + silver + cuarentena)
|   |-- job_fuelwatch_setup.yml     # crea catalogo, esquemas, volume y tablas (idempotente)
|   `-- job_fuelwatch_daily.yml     # 5 tareas, schedule, reintentos, email
|-- src/fuelwatch/                  # libreria reutilizable (pipeline + notebooks + tests)
|   |-- parsing.py                  # [VERIFICADO] normalizar_clave, parse_decimal_es, fecha_desde_ruta
|   |-- quality.py                  # [VERIFICADO] productos, rangos, reglas, volumen_aceptable
|   |-- transform.py                # [VERIFICADO] bronze_desde_texto, candidatos_precio, validos, cuarentena
|   |-- landing.py                  # validacion de ficheros de T1 (puro Python + dbutils inyectado)
|   `-- gold.py                     # SQL de MERGE SCD2, MERGE fact, dims y marts (genera strings)
|-- pipelines/
|   `-- fuelwatch_pipeline.py       # definiciones SDP (usa src/fuelwatch/transform.py)
|-- notebooks/                      # formato fuente .py con cabecera "# Databricks notebook source"
|   |-- 00_setup.py                 # job de setup
|   |-- 01_validar_landing.py       # T1
|   |-- 03_validar_silver.py        # T3
|   |-- 04_merge_gold.py            # T4
|   |-- 05_publicar_marts.py        # T5
|   `-- 06_bloque_g_lab.py          # experimento de optimizacion (manual)
|-- sql/
|   |-- 01_catalogo_y_tablas.sql    # DDL de referencia (lo ejecuta 00_setup.py)
|   |-- 02_consultas_validacion.sql # V01..V12 (seccion 13)
|   |-- 03_seguridad.sql            # bloque B (seccion 11)
|   `-- 04_optimizacion.sql         # bloque G (seccion 12)
|-- config/
|   `-- dev.yml                     # parametros no secretos (urls base, rutas, umbrales)
|-- tools/
|   |-- collector.py                # descarga de la API + subida al Volume
|   |-- inject_faults.py            # [VERIFICADO] Carga 2 y Carga 3
|   `-- subir_inyeccion.ps1         # sube data/inyeccion/inbox al Volume
|-- tests/                          # [VERIFICADO] conftest, fixtures sinteticas, test_*.py
|-- data/
|   |-- ref/ccaa.csv                # 19 CCAA (codigo INE -> nombre). Se sube a landing/ficheros/ref/
|   `-- sample/                     # 3 dias x 200 estaciones reales, para el target demo y la CI
|-- docs/
|   |-- arquitectura.png
|   |-- decisiones/                 # ADR-001..ADR-00N (1 pagina cada uno)
|   |-- evidencias/                 # capturas: <Bloque>_<nn>_<descripcion>.png
|   |-- verificaciones.md           # todo lo marcado VERIFICAR y su resultado
|   `-- proyecto.pdf
|-- presentation/dp750-fuelwatch.pptx
|-- .github/workflows/              # ci.yml, collect.yml, deploy.yml
|-- pyproject.toml
`-- .gitignore
```

## 3. Fuente de datos (API del MITECO)

- **Histórico de un día (fuente única del proyecto):**
  `GET {BASE}/EstacionesTerrestresHist/{dd-mm-aaaa}`, el snapshot completo del país en esa fecha.
- Snapshot actual (solo para pruebas): `GET {BASE}/EstacionesTerrestres/`.
- `BASE` primaria: `https://sedeaplicaciones.minetur.gob.es/ServiciosRESTCarburantes/PreciosCarburantes`
- `BASE` alternativa: `https://energia.serviciosmin.gob.es/ServiciosRestCarburantes/PreciosCarburantes`
- Sin autenticación. El `Content-Type` puede venir como `text/html`: parsear igualmente como JSON (`utf-8-sig`).

**Estructura**: claves de nivel superior `Fecha` (`"dd/mm/aaaa hh:mm:ss"`), `ListaEESSPrecio` (array),
`Nota`, `ResultadoConsulta` (`"OK"`). Cada estación tiene 41 claves, **todas string**:

`C.P.`, `Dirección`, `Horario`, `Latitud`, `Localidad`, `Longitud (WGS84)`, `Margen`, `Municipio`, `Provincia`,
`Remisión`, `Rótulo`, `Tipo Venta`, `% BioEtanol`, `% Éster metílico`, `IDEESS`, `IDMunicipio`, `IDProvincia`,
`IDCCAA` y 23 precios: `Precio Adblue`, `Precio Amoniaco`, `Precio Biodiesel`, `Precio Bioetanol`,
`Precio Biogas Natural Comprimido`, `Precio Biogas Natural Licuado`, `Precio Diésel Renovable`,
`Precio Gas Natural Comprimido`, `Precio Gas Natural Licuado`, `Precio Gases licuados del petróleo`,
`Precio Gasoleo A`, `Precio Gasoleo B`, `Precio Gasoleo Premium`, `Precio Gasolina 95 E10`,
`Precio Gasolina 95 E25`, `Precio Gasolina 95 E5`, `Precio Gasolina 95 E5 Premium`, `Precio Gasolina 95 E85`,
`Precio Gasolina 98 E10`, `Precio Gasolina 98 E5`, `Precio Gasolina Renovable`, `Precio Hidrogeno`, `Precio Metanol`.

La documentación oficial muestra los nombres codificados (`Precio_x0020_Gasoleo_x0020_A`).
`parsing.normalizar_clave` acepta las dos formas. VERIFICAR con el primer fichero real qué forma llega.

**Particularidades (tratarlas, no "arreglarlas" en origen)**
- Decimal con coma: `"1,559"`; coordenadas `"40,416775"`.
- Precio `""` = la estación **no vende** ese producto: se descarta, **no es un error**.
- Precio no vacío y no numérico (`"N/D"`) = error de calidad: `precio_no_numerico`.
- IDs con ceros a la izquierda: siempre STRING.
- Unidades: líquidos en EUR/l; GNC, GNL, biogás e hidrógeno en EUR/kg (ver `quality.PRODUCTOS`).
- `IDCCAA` trae el código, no el nombre: el nombre sale de `data/ref/ccaa.csv`. VERIFICAR el día 1 que los
  códigos coinciden con los INE (13 = Comunidad de Madrid) con `{BASE}/Listados/ComunidadesAutonomas/`.

## 4. Ventana de datos y cargas

| Carga | Fechas | Origen | Para qué |
| --- | --- | --- | --- |
| Carga 1 | lun 19-oct-2026 → dom 22-nov-2026 (35 días, 5 semanas ISO completas, 5 lunes) | `collector.py --desde 2026-10-19 --hasta 2026-11-22` | Backfill inicial |
| Carga 2 | lun 23-nov-2026 + 3 ficheros inyectados | `inject_faults.py carga2 --fecha 2026-11-23` | Incremental, duplicados, correcciones, SCD2, drift, cuarentena |
| Carga 3 | fichero truncado a 500 estaciones (fecha 2026-11-24) | `inject_faults.py carga3 --fecha 2026-11-24 --n 500` | Fallo controlado del job (Bloque F) |
| Diaria | desde el 25-nov, el día D-1 | `collect.yml` (GitHub Actions, 06:30 UTC) | Ejecuciones programadas reales |

Orden obligatorio para no pisar ficheros: descargar el día 23 **en local**, inyectar y subir. El colector diario
se activa después (25-nov) y empieza por el 24-nov.

## 5. Landing (Volume) y nombres de fichero

Volume `{catalog}.landing.ficheros` → `/Volumes/{catalog}/landing/ficheros/`

| Carpeta | Quién escribe | Quién lee |
| --- | --- | --- |
| `inbox/fecha=AAAA-MM-DD/` | colector / `subir_inyeccion.ps1` | T1 |
| `aceptados/fecha=AAAA-MM-DD/` | T1 (mueve) | Auto Loader (pipeline) |
| `rechazados/fecha=AAAA-MM-DD/` | T1 (mueve) | nadie (evidencia) |
| `ref/ccaa.csv` | setup | T4 (dim_geografia) |

Nombres válidos (regex de T1):
- Snapshot: `^estaciones_(\d{8})(_[a-z0-9]+)?\.json$`, por ejemplo `estaciones_20261123.json` o `estaciones_20261121_reenvio.json`.
- Corrección parcial: `^correcciones_(\d{8})_\d{2}\.json$`. Mismo formato JSON, solo las estaciones corregidas.
- La fecha del nombre debe coincidir con la partición `fecha=`.

## 6. Unity Catalog — esquema exacto

Catálogo `fuelwatch` (variable de bundle `catalog`; el target `demo` usa `fuelwatch_demo`). **Todo managed**.
Esquemas: `landing`, `bronze`, `silver`, `gold`, `ops`, `lab`.
Prefijos: `brz_`, `slv_`, `dim_`, `fct_`, `mart_`, `vw_`, `qr_`. Tags en todas las tablas: `capa`, `dominio=energia`,
`fuente=MITECO`, `licencia=datos_abiertos`. `COMMENT` en todas las tablas y columnas de gold.

### Bronze (pipeline)
`bronze.brz_precios_raw`: streaming table, una fila por estación y fichero. Generada por `transform.bronze_desde_texto`.

| Columna | Tipo | Origen |
| --- | --- | --- |
| fecha | DATE | partición `fecha=` de la ruta |
| fecha_api | STRING | `Fecha` del JSON |
| estacion | MAP<STRING,STRING> | elemento de `ListaEESSPrecio` **con las claves originales** |
| fichero | STRING | `_metadata.file_path` |
| fichero_mod_ts | TIMESTAMP | `_metadata.file_modification_time` |
| tipo_fichero | STRING | `snapshot` / `correccion` (por nombre) |
| ingest_ts | TIMESTAMP | `current_timestamp()` en la ingesta |

Motivo del mapa: las claves llevan espacios, puntos y tildes (no válidos como columnas Delta) y aparecen
productos nuevos. El mapa conserva el original y absorbe el schema drift.

### Silver (pipeline, materialized views)
`silver.slv_estaciones`: 1 fila por (id_estacion, fecha), solo snapshots (`transform.atributos_estacion`).
Columnas: `id_estacion, fecha, rotulo (UPPER), direccion, cp, localidad, municipio, provincia, id_municipio,
id_provincia, id_ccaa, latitud DOUBLE, longitud DOUBLE, margen, horario, tipo_venta, remision, pct_bioetanol,
pct_ester_metilico, coords_validas BOOLEAN, attr_hash STRING, fichero, fichero_mod_ts, tipo_fichero, ingest_ts`.
`attr_hash = sha2(rotulo||direccion||horario||margen||tipo_venta||remision)`: son los atributos SCD2.

`silver.slv_precios`: 1 fila por (id_estacion, fecha, id_producto) **válida** (`transform.validos`).
Columnas: `id_estacion, fecha, id_producto, precio DECIMAL(6,3), precio_raw, id_ccaa, latitud, longitud,
coords_validas, es_conocido, precio_min, precio_max, fichero, fichero_mod_ts, tipo_fichero, ingest_ts`.
Deduplicación (`transform._ultimo`): gana el fichero de corrección; si no, el `ingest_ts` más reciente. Las filas
con clave nula **no** se deduplican (deben llegar todas a cuarentena).

`ops.qr_precios_rechazados` (MV del pipeline, `transform.cuarentena`): mismas columnas + `motivo`.

### Gold (DDL en `sql/01_catalogo_y_tablas.sql`, escritas por T4/T5)

```sql
CREATE TABLE IF NOT EXISTS {cat}.gold.dim_estacion (
  sk_estacion BIGINT GENERATED ALWAYS AS IDENTITY,
  id_estacion STRING NOT NULL, rotulo STRING, direccion STRING, cp STRING, localidad STRING,
  municipio STRING, provincia STRING, id_municipio STRING, id_provincia STRING, id_ccaa STRING,
  latitud DOUBLE, longitud DOUBLE, margen STRING, horario STRING, tipo_venta STRING, remision STRING,
  attr_hash STRING NOT NULL,
  valido_desde DATE NOT NULL, valido_hasta DATE, es_actual BOOLEAN NOT NULL,
  actualizado_ts TIMESTAMP
) COMMENT 'Estaciones de servicio. SCD2 sobre rotulo, direccion, horario, margen, tipo_venta y remision; SCD1 sobre coordenadas y CP.';

CREATE TABLE IF NOT EXISTS {cat}.gold.dim_producto (
  id_producto STRING NOT NULL, nombre STRING, unidad STRING,
  precio_min DECIMAL(6,3), precio_max DECIMAL(6,3), es_conocido BOOLEAN,
  primera_fecha DATE, alta_ts TIMESTAMP
);

CREATE TABLE IF NOT EXISTS {cat}.gold.dim_geografia (
  id_municipio STRING NOT NULL, municipio STRING, id_provincia STRING, provincia STRING,
  id_ccaa STRING, ccaa STRING
);

CREATE TABLE IF NOT EXISTS {cat}.gold.dim_fecha (
  fecha DATE NOT NULL, anio INT, mes INT, dia INT, dia_semana INT, nombre_dia STRING,
  semana_iso INT, anio_iso INT, es_fin_de_semana BOOLEAN
);  -- 2026-01-01..2026-12-31 con sequence(); dia_semana ISO: 1 = lunes

CREATE TABLE IF NOT EXISTS {cat}.gold.fct_precio_diario (
  id_estacion STRING NOT NULL, id_producto STRING NOT NULL, fecha DATE NOT NULL, id_ccaa STRING,
  precio DECIMAL(6,3) NOT NULL, n_correcciones INT NOT NULL,
  primera_carga_ts TIMESTAMP, actualizado_ts TIMESTAMP, fichero_origen STRING
) CLUSTER BY (fecha, id_producto)
  COMMENT 'Precio diario por estacion y producto. Grano: estacion x producto x dia. Upsert idempotente.';
```

Marts (T5):
- `mart_precio_diario_ccaa`: `fecha, id_ccaa, ccaa, id_producto, n_estaciones, precio_medio, precio_mediana,
  precio_min, precio_max`. **Se crea una vez en setup** (lleva row filter) y T5 la reescribe con `INSERT OVERWRITE`.
- `mart_efecto_lunes`: `rotulo, id_ccaa, ccaa, id_producto, dia_semana, nombre_dia, n_obs, n_semanas,
  desviacion_media_pct`. `CREATE OR REPLACE TABLE ... AS` (sin row filter).
- `mart_ranking_rotulos`: `anio, mes, id_producto, rotulo, n_estaciones, precio_medio, ranking`.

**Definición del efecto lunes** (no cambiarla sin ADR): para cada (estación, producto, semana ISO) **con 7
observaciones**, `desviacion_pct = (precio - avg_semana) / avg_semana * 100`. Se promedia por día de la semana.
Rótulo en vigor ese día mediante join point-in-time con `dim_estacion`
(`fecha BETWEEN valido_desde AND coalesce(valido_hasta, DATE'9999-12-31')`). Solo rótulos con ≥ 50 estaciones.

### Ops
```sql
CREATE TABLE IF NOT EXISTS {cat}.ops.auditoria_ficheros (
  fichero STRING, fecha DATE, tipo_fichero STRING, sha256 STRING, n_estaciones INT,
  estado STRING,          -- ACEPTADO | RECHAZADO
  motivo STRING,          -- json_invalido | resultado_no_ok | nombre_invalido | fecha_no_coincide |
                          -- volumen_anomalo | correccion_demasiado_grande | duplicado_exacto
  bloqueante BOOLEAN, run_id STRING, ts TIMESTAMP);
CREATE TABLE IF NOT EXISTS {cat}.ops.control_cargas (
  proceso STRING, ultimo_ingest_ts TIMESTAMP, ultima_fecha DATE, run_id STRING, actualizado_ts TIMESTAMP);
CREATE TABLE IF NOT EXISTS {cat}.ops.dq_metricas (
  run_id STRING, tarea STRING, chequeo STRING, valor DOUBLE, esperado STRING, ok BOOLEAN, critico BOOLEAN, ts TIMESTAMP);
CREATE TABLE IF NOT EXISTS {cat}.ops.acl_ccaa (principal STRING, id_ccaa STRING);  -- '*' = todas; filas a mano
```

### Lab (Bloque G)
`lab.fct_precio_diario_baseline` y `lab.fct_precio_diario_opt` (sección 12). Optimización predictiva
desactivada en `lab` para que la tabla «antes» no se compacte sola:
`ALTER SCHEMA {cat}.lab DISABLE PREDICTIVE OPTIMIZATION` (VERIFICAR privilegios en Free Edition).

## 7. Pipeline (Lakeflow Spark Declarative Pipelines)

Un único pipeline serverless: `fuelwatch_bronze_silver`. Archivo `pipelines/fuelwatch_pipeline.py`.

```python
import sys
from pyspark import pipelines as dp   # VERIFICAR; si el runtime no lo acepta: import dlt as dp (mismos decoradores)

sys.path.append(spark.conf.get("bundle.sourcePath"))
from fuelwatch import quality, transform

CAT = spark.conf.get("fuelwatch.catalog")
ACEPTADOS = f"/Volumes/{CAT}/landing/ficheros/aceptados"

@dp.table(name=f"{CAT}.bronze.brz_precios_raw", comment="Snapshots del MITECO, una fila por estacion y fichero.")
def brz_precios_raw():
    raw = (spark.readStream.format("cloudFiles")
           .option("cloudFiles.format", "text")
           .option("wholetext", "true")
           .option("cloudFiles.partitionColumns", "")   # la fecha se extrae de la ruta en transform; VERIFICAR
           .load(ACEPTADOS)
           .select("value", "_metadata"))
    return transform.bronze_desde_texto(raw)

@dp.temporary_view(name="candidatos_precio")          # en API dlt: @dlt.view
def candidatos_precio():
    return transform.candidatos_precio(spark.read.table(f"{CAT}.bronze.brz_precios_raw"), spark)

@dp.materialized_view(name=f"{CAT}.silver.slv_precios", comment="Precios validos, formato largo.")
@dp.expect_all(quality.REGLAS_WARN)
@dp.expect_all_or_drop(quality.REGLAS_DROP)
def slv_precios():
    return spark.read.table("candidatos_precio")

@dp.materialized_view(name=f"{CAT}.ops.qr_precios_rechazados", comment="Cuarentena con motivo.")
def qr_precios_rechazados():
    return transform.cuarentena(spark.read.table("candidatos_precio"))

@dp.materialized_view(name=f"{CAT}.silver.slv_estaciones")
@dp.expect("coordenadas_en_espana", "coords_validas")
def slv_estaciones():
    return transform.atributos_estacion(spark.read.table(f"{CAT}.bronze.brz_precios_raw"))
```

Notas:
- `slv_precios` aplica las expectations `drop` sobre los candidatos; la cuarentena usa la condición inversa
  (`transform.cuarentena`) para guardar las filas con motivo. La identidad
  `candidatos = slv_precios + qr_precios_rechazados` se comprueba en T3.
- Publicar en varios esquemas con nombres totalmente cualificados requiere el modo de publicación por defecto
  de UC. VERIFICAR; si falla, crear las MV en `silver` y una vista en `ops`.
- No uses `AUTO CDC` para gold: el `MERGE` explícito es parte de la evidencia del Bloque D.

## 8. Reglas de calidad

Definidas como datos en `src/fuelwatch/quality.py` (fuente única):

| Regla | Dónde | Acción | Condición |
| --- | --- | --- | --- |
| `clave_valida` | pipeline | drop + cuarentena | `id_estacion` no nulo ni vacío, `fecha` e `id_producto` no nulos |
| `precio_valido` | pipeline | drop + cuarentena | precio parseable **y** dentro del rango de su producto (`quality.PRODUCTOS`; desconocido: 0,30–5,00) |
| `coordenadas_en_espana` | pipeline | warn | lat 27–44, lon −19–5 |
| `producto_conocido` | pipeline | warn | `id_producto` en el catálogo (detecta schema drift) |
| `volumen_esperado` | T1 | rechazar fichero + **fallar job** | snapshot dentro de ±10 % de la mediana de los últimos 7 aceptados; sin historial (<3), ≥ 9.000 estaciones (target demo: 100) |
| `correccion_acotada` | T1 | rechazar + fallar | una corrección tiene ≤ 1 % de las estaciones del último snapshot |
| `duplicado_exacto` | T1 | rechazar, **no** bloquea | sha256 ya ACEPTADO en `ops.auditoria_ficheros` |

Motivos de cuarentena (`quality.EXPR_MOTIVO`, primera regla que falla): `clave_invalida`, `precio_no_numerico`,
`precio_fuera_de_rango`.

**Recalibrado obligatorio tras la Carga 1 (fase F5):** calcular p0,1 y p99,9 por producto en `slv_precios` +
cuarentena. Si algún rango corta precios reales, ajustarlo en `quality.PRODUCTOS`, anotarlo en un ADR y
documentar el antes y el después. Unidades de amoniaco y metanol: VERIFICAR.

## 9. Gold: MERGE (T4, `notebooks/04_merge_gold.py` + `src/fuelwatch/gold.py`)

Orden en T4: `dim_producto` → `dim_geografia` → `dim_estacion` (SCD2) → `fct_precio_diario` → `control_cargas`.
Todo idempotente: relanzar T4 sin datos nuevos produce 0 inserciones y 0 actualizaciones.

**dim_estacion (SCD2 + SCD1).** Procesar cada `fecha` de `slv_estaciones` mayor que
`control_cargas.ultima_fecha` (proceso `dim_estacion`), **en orden ascendente**, una `MERGE` por fecha.
Los cambios con fecha anterior a la última procesada se ignoran y se registran en `dq_metricas` (limitación
documentada).

```sql
MERGE INTO {cat}.gold.dim_estacion AS t
USING (
  SELECT u.id_estacion AS merge_key, u.* FROM upd_estaciones u
  UNION ALL
  SELECT NULL AS merge_key, u.*
  FROM upd_estaciones u
  JOIN {cat}.gold.dim_estacion d ON d.id_estacion = u.id_estacion AND d.es_actual
  WHERE d.attr_hash <> u.attr_hash
) AS s
ON t.id_estacion = s.merge_key AND t.es_actual
WHEN MATCHED AND t.attr_hash <> s.attr_hash THEN UPDATE SET
  t.es_actual = false, t.valido_hasta = date_sub(s.fecha, 1), t.actualizado_ts = current_timestamp()
WHEN MATCHED AND (NOT (t.latitud <=> s.latitud) OR NOT (t.longitud <=> s.longitud) OR NOT (t.cp <=> s.cp)) THEN UPDATE SET
  t.latitud = s.latitud, t.longitud = s.longitud, t.cp = s.cp, t.actualizado_ts = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
  id_estacion, rotulo, direccion, cp, localidad, municipio, provincia, id_municipio, id_provincia, id_ccaa,
  latitud, longitud, margen, horario, tipo_venta, remision, attr_hash, valido_desde, valido_hasta, es_actual, actualizado_ts)
VALUES (
  s.id_estacion, s.rotulo, s.direccion, s.cp, s.localidad, s.municipio, s.provincia, s.id_municipio, s.id_provincia,
  s.id_ccaa, s.latitud, s.longitud, s.margen, s.horario, s.tipo_venta, s.remision, s.attr_hash, s.fecha, NULL, true,
  current_timestamp())
```
`upd_estaciones` = vista temporal con `slv_estaciones` filtrada a esa fecha y `id_estacion IS NOT NULL`.

**fct_precio_diario (upsert).** `upd_precios` = filas de `slv_precios` con `ingest_ts >
control_cargas.ultimo_ingest_ts` (proceso `fct_precio_diario`). La marca de agua va por **ingest_ts, no por
fecha**: así entran las correcciones de días ya cargados.

```sql
MERGE INTO {cat}.gold.fct_precio_diario AS t
USING upd_precios AS s
ON t.id_estacion = s.id_estacion AND t.id_producto = s.id_producto AND t.fecha = s.fecha
WHEN MATCHED AND t.precio <> s.precio THEN UPDATE SET
  t.precio = s.precio, t.n_correcciones = t.n_correcciones + 1,
  t.actualizado_ts = current_timestamp(), t.fichero_origen = s.fichero
WHEN NOT MATCHED THEN INSERT
  (id_estacion, id_producto, fecha, id_ccaa, precio, n_correcciones, primera_carga_ts, actualizado_ts, fichero_origen)
VALUES (s.id_estacion, s.id_producto, s.fecha, s.id_ccaa, s.precio, 0, current_timestamp(), current_timestamp(), s.fichero)
```
Tras cada MERGE, leer `operationMetrics` de la última versión (`DESCRIBE HISTORY ... LIMIT 1`) y guardar en
`dq_metricas` `numTargetRowsInserted` y `numTargetRowsUpdated` (evidencia de Carga 1 vs Carga 2).

**dim_producto**: `MERGE` desde `quality.PRODUCTOS` (es_conocido = true) + `id_producto` distintos de
`slv_precios` que no estén (es_conocido = false, rango desconocido, `primera_fecha`).
**dim_geografia**: `MERGE` SCD1 por `id_municipio` desde `slv_estaciones` (último día) + `ref/ccaa.csv`.

## 10. Job y bundle

### Job diario `job_fuelwatch_daily` (secuencial, dentro del límite de 5 tareas)

| Tarea | Tipo | Hace | Reintentos | Falla si |
| --- | --- | --- | --- | --- |
| `t1_validar_landing` | notebook | valida cada fichero de `inbox/`, calcula sha256 y nº de estaciones, lo mueve a `aceptados/` o `rechazados/` y escribe `auditoria_ficheros` | 0 (error de datos, no transitorio) | algún rechazo bloqueante en esta ejecución |
| `t2_pipeline` | pipeline_task | actualiza bronze, silver y cuarentena | 1 (transitorio) | el pipeline falla |
| `t3_validar_silver` | notebook | unicidad, claves no nulas, `candidatos = válidos + cuarentena` por fecha, toda fecha aceptada presente en `slv_estaciones` → `dq_metricas` | 0 | algún chequeo crítico KO |
| `t4_merge_gold` | notebook | sección 9 | 1 (MERGE idempotente) | error |
| `t5_publicar_marts` | notebook | marts + post-chequeos: filas nuevas en fact = filas en `upd_precios`; 1 versión vigente por estación; sin solapes SCD2 | 0 | post-chequeo KO |

Parámetros del job (widgets): `catalog`, `tolerancia_volumen` (0.10), `min_estaciones_sin_historial` (9000).
Schedule: `0 0 8 * * ?` Europe/Madrid. Email `on_failure`. Timeout por tarea: 30 min.

### `databricks.yml` (base)
```yaml
bundle:
  name: fuelwatch_es

include:
  - resources/*.yml

variables:
  catalog:
    description: Catalogo de Unity Catalog
    default: fuelwatch
  notification_email:
    description: Email de avisos. Se pasa con BUNDLE_VAR_notification_email (nunca en el repo)
  min_estaciones_sin_historial:
    default: 9000

targets:
  dev:
    mode: development
    default: true
    presets:
      trigger_pause_status: UNPAUSED   # en development los schedules nacen pausados
  demo:
    mode: development
    variables:
      catalog: fuelwatch_demo
      min_estaciones_sin_historial: 100
```

Pipeline (`resources/pipeline_fuelwatch.yml`): `serverless: true`, `catalog: ${var.catalog}`, `schema: silver`,
`libraries: [{file: {path: ../pipelines/fuelwatch_pipeline.py}}]`, `configuration:` `fuelwatch.catalog:
${var.catalog}` y `bundle.sourcePath: ${workspace.file_path}/src`.
Notebooks: añaden `src` al `sys.path` con `os.path.abspath("../src")` y leen parámetros con `dbutils.widgets.get`.
Recuerda: solo puede haber **un pipeline activo** a la vez en Free Edition. No despliegues `dev` y `demo` a la vez
sin parar uno.

### GitHub Actions
- `ci.yml` (push y PR): `ruff check .`, `pytest` (unitarios) y un job con `actions/setup-java` (temurin 17) +
  `pip install -e .[dev,spark]` + `pytest -m spark`. Con secretos disponibles (push a `main`):
  `databricks bundle validate -t dev`.
- `deploy.yml` (`workflow_dispatch`, input `target` = dev/demo): `databricks/setup-cli`, `bundle validate`,
  `bundle deploy -t $TARGET`. Variables de entorno: `DATABRICKS_HOST`, `DATABRICKS_TOKEN`,
  `BUNDLE_VAR_notification_email` desde secrets.
- `collect.yml` (`schedule: 30 6 * * *` + `workflow_dispatch`): `python tools/collector.py --ayer --subir`.
  Se habilita el 25-nov.

### `tools/collector.py` (especificación)
- `--desde/--hasta AAAA-MM-DD` o `--ayer`; `--salida data/landing`; `--subir`; `--profile` (opcional, local).
- Descarga `EstacionesTerrestresHist/{dd-mm-aaaa}` con la URL primaria y, si falla, la alternativa. 3 reintentos
  con backoff (2, 4, 8 s), timeout 120 s, 1 s de pausa entre días, `User-Agent` identificable.
- Valida antes de guardar: JSON parseable, `ResultadoConsulta == "OK"`, `len(ListaEESSPrecio) > 0`.
- Guarda **los bytes tal cual** en `data/landing/fecha=AAAA-MM-DD/estaciones_AAAAMMDD.json`.
- `--subir`: `databricks fs cp <local> dbfs:/Volumes/{catalog}/landing/ficheros/inbox/fecha=.../ --overwrite`
  (con `--profile` en local; con variables de entorno en Actions). Si el fichero ya existe en `aceptados/`, no sube.
- Tests con `requests` mockeado (`unittest.mock`), sin red.

## 11. Gobierno y seguridad (`sql/03_seguridad.sql`)

Identidades: Hugo (admin, owner) y una segunda cuenta suya invitada como usuario. Grupo `analistas_madrid` si la
UI lo permite (VERIFICAR el día 1).

```sql
-- 1. Privilegios minimos para el analista (grupo o usuario)
GRANT USE CATALOG ON CATALOG fuelwatch TO `analistas_madrid`;
GRANT USE SCHEMA ON SCHEMA fuelwatch.gold TO `analistas_madrid`;
GRANT SELECT ON TABLE fuelwatch.gold.fct_precio_diario TO `analistas_madrid`;
GRANT SELECT ON TABLE fuelwatch.gold.mart_precio_diario_ccaa TO `analistas_madrid`;
GRANT SELECT ON TABLE fuelwatch.gold.dim_producto TO `analistas_madrid`;
GRANT SELECT ON TABLE fuelwatch.gold.dim_fecha TO `analistas_madrid`;
SHOW GRANTS ON SCHEMA fuelwatch.gold;
-- Evidencia: como analista, SELECT sobre bronze -> error de permisos. Despues:
REVOKE SELECT ON TABLE fuelwatch.gold.dim_producto FROM `analistas_madrid`;

-- 2. Row filter por CCAA con tabla de mapeo (funciona con o sin grupos)
CREATE OR REPLACE FUNCTION fuelwatch.gold.rf_ccaa(p_id_ccaa STRING)
RETURNS BOOLEAN
RETURN EXISTS (
  SELECT 1 FROM fuelwatch.ops.acl_ccaa a
  WHERE a.principal = current_user() AND (a.id_ccaa = '*' OR a.id_ccaa = p_id_ccaa)
);
ALTER TABLE fuelwatch.gold.fct_precio_diario SET ROW FILTER fuelwatch.gold.rf_ccaa ON (id_ccaa);
ALTER TABLE fuelwatch.gold.mart_precio_diario_ccaa SET ROW FILTER fuelwatch.gold.rf_ccaa ON (id_ccaa);
-- A mano en Databricks (no versionar): INSERT INTO fuelwatch.ops.acl_ccaa VALUES ('<email_admin>', '*'), ('<email_analista>', '13');

-- 3. Metadatos y gobierno
ALTER TABLE fuelwatch.gold.fct_precio_diario SET TAGS ('capa'='gold','dominio'='energia','fuente'='MITECO','licencia'='datos_abiertos');
COMMENT ON TABLE fuelwatch.gold.fct_precio_diario IS 'Precio diario por estacion y producto (EUR/l o EUR/kg segun dim_producto).';
ALTER TABLE fuelwatch.gold.fct_precio_diario ALTER COLUMN precio COMMENT 'Precio de venta al publico. Unidad en dim_producto.unidad';
DESCRIBE TABLE EXTENDED fuelwatch.gold.fct_precio_diario;
```

Riesgos que **hay que comprobar en F7** antes de dar el bloque por cerrado (anotar en `docs/verificaciones.md`):
- **El admin necesita su fila `'*'` en `acl_ccaa`**. Sin ella, el propio job (que corre como Hugo) no ve filas al
  hacer el `MERGE`.
- Que `MERGE` e `INSERT OVERWRITE` funcionan sobre tablas con row filter. Prueba primero en una tabla
  `ops.tmp_rf_prueba`. Si no funcionan: quitar el filtro de la fact y usar la vista dinámica
  `gold.vw_precios_region` con el mismo `EXISTS`.
- Si el analista necesita `SELECT` sobre `ops.acl_ccaa` para que el filtro se evalúe. Si es así, concederlo y explicarlo.

Evidencias: `SHOW GRANTS`, error de permisos del analista en bronze, la misma `SELECT count(*), id_ccaa ...`
con las dos identidades, captura de tags/comentarios y del linaje bronze → mart en Catalog Explorer.

## 12. Bloque G — experimento (`notebooks/06_bloque_g_lab.py` + `sql/04_optimizacion.sql`)

1. **Antes**: `lab.fct_precio_diario_baseline` con el esquema de la fact **sin** `CLUSTER BY`, cargada con **un
   `INSERT` por fecha** (35+ commits, muchos ficheros pequeños). Vista `lab.vw_precios_completa` = baseline +
   todas las dimensiones (`SELECT *`, join point-in-time con `dim_estacion`).
   Consulta A: mediana del precio del Gasóleo A por CCAA y día de la semana en toda la ventana, filtrando sobre la vista.
2. **Después**: `lab.fct_precio_diario_opt` = CTAS de la baseline con `CLUSTER BY (fecha, id_producto)` +
   `OPTIMIZE` + `ANALYZE TABLE ... COMPUTE STATISTICS FOR ALL COLUMNS`. Consulta B: proyecta solo
   `fecha, id_ccaa, precio`, filtra `id_producto = 'gasoleo_a'` y la fecha **antes** del join, y usa `id_ccaa`
   desnormalizado (sin join con `dim_estacion`).
3. **Protocolo**: en el SQL warehouse, `SET use_cached_result = false;`. 3 ejecuciones de cada consulta y la
   mediana. Del Query Profile: duración, ficheros leídos y podados, bytes leídos, filas escaneadas, bytes de
   shuffle. `DESCRIBE DETAIL` (numFiles, sizeInBytes) de ambas tablas. `DESCRIBE HISTORY` de la baseline para
   demostrar que no se ha compactado sola.
4. Resultado en `docs/evidencias/G_tabla_antes_despues.md`, con los números medidos (nunca estimados) y la
   explicación, incluida una posible mejora pequeña por el volumen modesto (~2 millones de filas).

## 13. Consultas de validación (`sql/02_consultas_validacion.sql`)

Usar `fuelwatch` literal y el comentario `-- V0n: <qué demuestra> | evidencia: <Bloque>`.

```sql
-- V01: reconciliacion por fecha landing -> bronze -> silver/cuarentena -> gold | C, E
SELECT b.fecha, b.filas_bronze, s.validos, q.rechazados, f.filas_fact
FROM (SELECT fecha, count(*) filas_bronze FROM fuelwatch.bronze.brz_precios_raw GROUP BY fecha) b
LEFT JOIN (SELECT fecha, count(*) validos FROM fuelwatch.silver.slv_precios GROUP BY fecha) s USING (fecha)
LEFT JOIN (SELECT fecha, count(*) rechazados FROM fuelwatch.ops.qr_precios_rechazados GROUP BY fecha) q USING (fecha)
LEFT JOIN (SELECT fecha, count(*) filas_fact FROM fuelwatch.gold.fct_precio_diario GROUP BY fecha) f USING (fecha)
ORDER BY b.fecha;

-- V02: unicidad de la clave de negocio | D
SELECT count(*) AS filas, count(DISTINCT id_estacion, id_producto, fecha) AS claves FROM fuelwatch.gold.fct_precio_diario;

-- V03: metricas de cada MERGE (Carga 1 vs Carga 2) | D
DESCRIBE HISTORY fuelwatch.gold.fct_precio_diario;

-- V04: time travel: filas por fecha en la version de la Carga 1 vs ahora | D
SELECT 'carga1' AS foto, fecha, count(*) FROM fuelwatch.gold.fct_precio_diario VERSION AS OF {version_carga1} GROUP BY fecha
UNION ALL
SELECT 'actual', fecha, count(*) FROM fuelwatch.gold.fct_precio_diario GROUP BY fecha ORDER BY fecha, foto;

-- V05: SCD2 de la estacion inyectada (id en data/inyeccion/expected_carga2.json) | D
SELECT id_estacion, rotulo, valido_desde, valido_hasta, es_actual FROM fuelwatch.gold.dim_estacion
WHERE id_estacion = '{id_scd2}' ORDER BY valido_desde;

-- V06: integridad SCD2: 1 vigente por estacion y sin solapes | D
SELECT id_estacion FROM fuelwatch.gold.dim_estacion GROUP BY id_estacion HAVING sum(CASE WHEN es_actual THEN 1 ELSE 0 END) <> 1;
SELECT a.id_estacion FROM fuelwatch.gold.dim_estacion a JOIN fuelwatch.gold.dim_estacion b
  ON a.id_estacion = b.id_estacion AND a.sk_estacion < b.sk_estacion
 AND a.valido_desde <= coalesce(b.valido_hasta, DATE'9999-12-31') AND b.valido_desde <= coalesce(a.valido_hasta, DATE'9999-12-31');

-- V07: cuarentena por motivo y fecha | E
SELECT fecha, motivo, count(*) FROM fuelwatch.ops.qr_precios_rechazados GROUP BY ALL ORDER BY fecha, motivo;

-- V08: schema drift detectado | E
SELECT * FROM fuelwatch.gold.dim_producto WHERE NOT es_conocido;

-- V09: auditoria de ficheros (aceptados, rechazados y motivo) | C, F
SELECT fecha, fichero, estado, motivo, bloqueante, n_estaciones FROM fuelwatch.ops.auditoria_ficheros ORDER BY ts DESC;

-- V10: correcciones aplicadas | D
SELECT id_estacion, id_producto, fecha, precio, n_correcciones FROM fuelwatch.gold.fct_precio_diario WHERE n_correcciones > 0;

-- V11: efecto lunes, resumen nacional por producto | negocio
SELECT id_producto, nombre_dia, round(avg(desviacion_media_pct), 3) AS desviacion_pct, sum(n_obs) AS n_obs
FROM fuelwatch.gold.mart_efecto_lunes WHERE id_producto IN ('gasoleo_a', 'gasolina_95_e5')
GROUP BY id_producto, dia_semana, nombre_dia ORDER BY id_producto, dia_semana;

-- V12: metricas de calidad de la ultima ejecucion | E, F
SELECT * FROM fuelwatch.ops.dq_metricas WHERE run_id = (SELECT max_by(run_id, ts) FROM fuelwatch.ops.dq_metricas);
```

**Resultados esperados tras la Carga 2** (comparar con `data/inyeccion/expected_carga2.json`, que el inyector
calcula con los datos reales):

| Prueba | Esperado |
| --- | --- |
| Bronze, fichero del 23 | estaciones originales + 3 (duplicados) |
| Cuarentena del 23 | `precio_no_numerico` = 1, `precio_fuera_de_rango` = 2, `clave_invalida` = nº de precios de la estación sin IDEESS |
| Aviso de coordenadas | las filas de la estación con latitud 99 pasan, con `coords_validas = false` |
| `dim_producto` | 1 fila nueva `gasolina_sintetica`, `es_conocido = false`; 10 filas en la fact |
| SCD2 | la estación de `expected.scd2` con 2 versiones; la nueva con rótulo `FUELWATCH DEMO SCD2` |
| Corrección del 22 | 2 filas con `n_correcciones = 1` y el precio nuevo |
| Reenvío del 21 | ninguna fila nueva ni actualizada del 21 |
| Copia exacta del 20 | `RECHAZADO / duplicado_exacto / bloqueante = false`; el job **no** falla por ello |
| Carga 3 (24, 500 estaciones) | `RECHAZADO / volumen_anomalo / bloqueante = true`; job FAILED en T1, email recibido |

## 14. Inyección de fallos (`tools/inject_faults.py`, ya verificado)

Semilla 750. Lee los snapshots reales de `data/landing/` y escribe en `data/inyeccion/inbox/` con la misma
estructura del Volume, más `expected_carga2.json` / `expected_carga3.json`.

```powershell
python tools/inject_faults.py carga2 --base data/landing --salida data/inyeccion --fecha 2026-11-23
python tools/inject_faults.py carga3 --base data/landing --salida data/inyeccion --fecha 2026-11-24 --n 500
```

Carga 2 genera 4 ficheros:
1. `fecha=2026-11-23/estaciones_20261123.json`: snapshot real con 3 estaciones duplicadas, 5 corruptos
   (`N/D`, `0,000`, `9,999`, `IDEESS` vacío, latitud 99), 1 cambio de rótulo (estación de la CCAA 13) y el
   producto nuevo `Precio Gasolina Sintética` = 1,999 en 10 estaciones.
2. `fecha=2026-11-22/correcciones_20261122_01.json`: 2 estaciones con Gasóleo A +0,050 €.
3. `fecha=2026-11-21/estaciones_20261121_reenvio.json`: mismo contenido re-serializado (otro sha256).
4. `fecha=2026-11-20/estaciones_20261120.json`: copia byte a byte de un fichero ya aceptado.

Subida (`tools/subir_inyeccion.ps1`, a crear en F2):
```powershell
databricks fs cp -r data/inyeccion/inbox dbfs:/Volumes/fuelwatch/landing/ficheros/inbox --profile fuelwatch
```

## 15. Orden de construcción (fases con checkpoint)

Prioridad si falta tiempo: A–F antes que G–H. Cada fase termina en commit con mensaje convencional
(`feat:`, `fix:`, `test:`, `docs:`, `ci:`) en una rama `feature/fN-...` y PR a `main` con la CI en verde.

| Fase | Entregable | Hecho cuando |
| --- | --- | --- |
| F0 | `.gitignore`, README esqueleto (7 apartados), `ci.yml`, `config/dev.yml`, `data/ref/ccaa.csv` | CI verde en GitHub |
| F1 | Revisar la librería verificada; añadir `landing.py` (reglas de T1 puras) + tests | `pytest` verde; T1 testeable sin Databricks |
| F2 | `collector.py` + tests con mock, `subir_inyeccion.ps1` | Backfill de 35 días en `data/landing/` (lo lanza Hugo) |
| F3 | `sql/01_catalogo_y_tablas.sql`, `notebooks/00_setup.py`, `resources/job_fuelwatch_setup.yml` | DDL idempotente (2 ejecuciones = mismo estado) |
| F4 | `pipelines/fuelwatch_pipeline.py`, `resources/pipeline_fuelwatch.yml` | Carga 1 en bronze/silver; reconciliación V01 cuadra |
| F5 | `gold.py`, notebooks T1, T3, T4, T5, `resources/job_fuelwatch_daily.yml` | Carga 1 en gold; V02 y V06 limpias; rangos recalibrados |
| F6 | `deploy.yml`, `collect.yml`, `databricks.yml` completo, target `demo` + `data/sample/` | `bundle validate` OK en dev y demo |
| F7 | `sql/03_seguridad.sql` + comprobaciones de la sección 11 | Las dos identidades ven conteos distintos |
| F8 | Bloque G, `sql/02` y `sql/04`, ADR, `verificaciones.md`, README final | Lista de evidencias de la sección 16 completa |

## 16. Evidencias (nombres en `docs/evidencias/`)

| Bloque | Capturas mínimas |
| --- | --- |
| A | `A_01_catalog_explorer.png` (árbol fuelwatch), `A_02_volume_landing.png`, `A_03_computo.png` (serverless + warehouse) |
| B | `B_01_show_grants.png`, `B_02_analista_permission_denied.png`, `B_03_row_filter_dos_identidades.png`, `B_04_tags_comentarios.png`, `B_05_linaje.png` |
| C | `C_01_auditoria_ficheros.png` (V09), `C_02_reconciliacion.png` (V01) |
| D | `D_01_history_carga1_vs_carga2.png` (V03), `D_02_time_travel.png` (V04), `D_03_scd2.png` (V05), `D_04_correcciones.png` (V10) |
| E | `E_01_pipeline_expectations.png` (métricas del pipeline), `E_02_cuarentena.png` (V07), `E_03_schema_drift.png` (V08) |
| F | `F_01_job_dag.png`, `F_02_run_ok.png`, `F_03_run_fallida_carga3.png`, `F_04_email_fallo.png`, `F_05_historial.png` |
| G | `G_01_query_profile_antes.png`, `G_02_query_profile_despues.png`, `G_tabla_antes_despues.md` |
| H | `H_01_ci_verde.png`, `H_02_bundle_deploy.png`, `H_03_reproduccion_demo.png` |

## 17. Convenciones

- Python 3.11+, `ruff` (línea 120, reglas E, F, I, B, UP), type hints en `src/`.
- Funciones puras en `src/` y testeadas; notebooks finos que solo orquestan.
- SQL en mayúsculas para palabras clave, nombres totalmente cualificados `catalogo.esquema.tabla`.
- Notebooks: cabecera `# Databricks notebook source`, celdas `# COMMAND ----------`, primer bloque de widgets.
- Cada tarea del job escribe al menos una fila en `ops.dq_metricas` con `run_id` (`{{job.run_id}}` como parámetro).
- ADR: `docs/decisiones/ADR-00N-titulo.md` con Contexto, Decisión, Alternativas y Consecuencias (máx. 1 página).
  Mínimos: colector externo, bronze como mapa, managed vs external, MERGE explícito vs AUTO CDC,
  watermark por ingest_ts, rangos por producto, row filter con tabla de mapeo.

## 18. Comprobaciones del día 1 (Hugo, antes de F4)

- [ ] ¿Responde la API desde un notebook (`requests.get` a la URL base)? Si no, colector externo (previsto).
- [ ] Segunda identidad invitada en *Settings → Identity and access*. ¿Se pueden crear grupos?
- [ ] PAT creado (*Settings → Developer → Access tokens*) y perfil `fuelwatch` en la CLI.
- [ ] `CREATE CATALOG fuelwatch` funciona.
- [ ] Forma real de las claves del JSON (con espacios o `_x0020_`) y códigos `IDCCAA`.
