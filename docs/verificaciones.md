# Verificaciones

| Qué | Cómo se comprobó / cómo comprobarlo | Resultado |
| --- | --- | --- |
| URL de la API que responde | `curl .../EstacionesTerrestresHist/22-11-2026` desde el PC | OK con `energia.serviciosmin.gob.es` (HTTP 200, `application/json`, 12,4 MB, 11.547 estaciones) |
| Forma de las claves (espacios o `_x0020_`) | Fichero real del 22-nov | **Con espacios y tildes** (`Precio Gasoleo A`, `Rótulo`). 41 claves, todas string. `normalizar_clave` las reconoce todas (`tests/test_api_real.py`) |
| Productos de la API vs `quality.PRODUCTOS` | Fichero real | Los 23 coinciden |
| Códigos `IDCCAA` | `Listados/ComunidadesAutonomas/` + provincias del fichero | Numeración MITECO, **no INE**: 07 = Castilla-La Mancha, 08 = Castilla y León. 13 = Madrid. `data/ref/ccaa.csv` sigue al MITECO |
| Rangos de precio (16→23-nov, 8 días) | p0,1 / p99,9 por producto | Ningún precio real fuera de rango salvo **AdBlue 3,413 €/l** (una estación, los 8 días; p99,9 de AdBlue = 2,180). Se mantiene el rango 0,30–3,00: va a cuarentena como `precio_fuera_de_rango` (1 fila por día). Por eso el 23-nov hay 3 `precio_fuera_de_rango` (2 inyectados + AdBlue) |
| Unidades de amoniaco y metanol | — | Sin precios en la ventana: sigue pendiente |
| `os.walk` / `open()` sobre `/Volumes` en serverless | Job del 03-dic-2026 | OK (T1 auditó los 12 ficheros) |
| `spark.read.format("text").option("wholetext")` + `_metadata` sobre Volumes | Job del 03-dic-2026 | OK (bronze cargado, V01) |
| `SET TIME ZONE 'UTC'` en serverless | Ejecutar cualquier notebook (si falla solo avisa) | VERIFICAR |
| `ALTER TABLE ... SET TAGS` en Free Edition | Catalog Explorer tras el notebook 03 | OK (captura `B_01`) |
| MERGE e INSERT OVERWRITE con row filter | Relanzar el job tras `sql/03_seguridad.sql` | VERIFICAR (fila `*` del admin en `ops.acl_ccaa` antes) |
| Incremental de bronze con un fichero del mismo nombre | Carga 2: `estaciones_20261123.json` inyectado tras el original | **FALLO**: T1 lo acepta (11.558 estaciones, otro sha256) pero bronze compara por ruta `fecha=/fichero` y lo salta (bronze del 23 = 11.555). Arreglo pendiente: identificar por sha256 |
