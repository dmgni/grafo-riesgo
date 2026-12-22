# Red de Relaciones · PLA / Fraude (PoC)

Multigrafo de riesgo sobre Databricks con una app para analistas: se ingresa un RUT, una lista de RUT
o un ID de nodo y se explora su red por saltos, filtrando por periodo y tipo de relación. Al pasar el cursor
sobre un nodo o una relación se ve su detalle, y al hacer clic en una relación se listan sus transacciones.

```
Fuentes (tablas del banco)                    Tablas grafo_* (Delta, Unity Catalog)               Databricks App
┌──────────────────────────┐   notebook 02   ┌───────────────────────────────────────┐  SQL      ┌──────────────────────┐
│ transferencias           │  ───────────▶   │ grafo_detalle_eventos  (src,dst)      │ ◀──────── │ FastAPI + Cytoscape  │
│ compras TC / TD          │   clase         │ grafo_aristas          (src,dst)      │ warehouse │ · RUT / lista / ID   │
│ logins / dispositivos    │   Fuentes       │ grafo_nodos            (node_id)      │           │ · saltos, periodo    │
│ malla societaria         │                 │ grafo_adyacencia       (node_id)  ◀── │ 1 query   │ · tooltips, detalle  │
│ vínculos familiares      │                 │ grafo_meta / grafo_casos_demo         │ por salto │ · drill-down, CSV    │
│ clientes, alertas        │                 └───────────────────────────────────────┘           └──────────────────────┘
```

## Qué incluye

| Ruta | Qué es |
|---|---|
| `src/grafo_riesgo/sintetico.py` | Generador de datos sintéticos (6.000 personas, 600 empresas, ~140 mil transferencias, ~280 mil compras, ~290 mil logins) con 4 casos plantados |
| `src/grafo_riesgo/construccion.py` | Pipeline Spark: contrato `Fuentes` → aristas, nodos con features, métricas de red, score y tabla de adyacencia |
| `src/grafo_riesgo/fuentes_banco_plantilla.py` | Plantilla para conectar las tablas reales del banco |
| `notebooks/01_datos_sinteticos.py` | Crea las tablas fuente sintéticas (solo PoC) |
| `notebooks/02_construir_multigrafo.py` | Construye el grafo (lo que se programa a diario en el banco) |
| `notebooks/03_permisos_app.py` | GRANT de lectura sobre `grafo_*` (y escritura en `grafo_auditoria`) para la app |
| `notebooks/06_patrones.py` | Hallazgos de la búsqueda de patrones, validación contra casos plantados, catálogo y laboratorio para probar motivos |
| `src/grafo_riesgo/patrones.py` | Motor de motivos (spark o GraphFrames) y catálogo de patrones |
| `notebooks/05_explorar_datos.py` | Exploración de solo lectura: fuentes, casos plantados, grafo, score y la red de un RUT |
| `docs/DOCUMENTACION_TECNICA.md` | Qué se construyó, cada grafo y tabla, features, reglas del score, funciones, cómo adaptarlo y extenderlo |
| `notebooks/04_prueba_carga.py` | Multiplica los datos y mide p50/p95 de la app contra el warehouse, con concurrencia |
| `src/grafo_riesgo/escala.py` | Generador de volumen en Spark (factor ×N, comercios compartidos como hubs reales) |
| `app/` | Databricks App (FastAPI + Cytoscape.js incluido localmente, sin CDN) |
| `databricks.yml` | Bundle con targets `personal` y `banco` |
| `scripts/ejecutar_local.py`, `scripts/captura_ui.py` | Desarrollo y prueba sin Databricks |

## Modelo del multigrafo

**Nodos**: `PERSONA`, `EMPRESA` (ID = RUT normalizado `12345678-9`), `DISPOSITIVO` (`DEV-…`), `COMERCIO` (`COM-…`).

**Aristas** (varias por par de nodos, por eso es un multigrafo):

| Tipo | Dirección | Temporal | Atributos |
|---|---|---|---|
| `TRANSFERENCIA` | ordenante → beneficiario | agregada por día | n° operaciones, monto total y máximo, primera y última fecha |
| `COMPRA_TC`, `COMPRA_TD` | titular → comercio | agregada por día | ídem |
| `DISPOSITIVO` | RUT → dispositivo | agregada por día | n° sesiones; IP y SO en el detalle |
| `SOCIETARIA` | socio → sociedad | vigencia desde/hasta | rol (socio, rep. legal), % participación |
| `FAMILIAR` | no dirigida | vigente | parentesco, fuente |

Las aristas transaccionales se guardan en **dos granos**: `MES` y `DIA`. Para un periodo cualquiera la app lee los
meses completos desde las filas mensuales y solo los días de los meses de los bordes desde las diarias: el resultado
es exacto (verificado contra los eventos crudos) y lee hasta ~30 veces menos filas que con solo grano diario.

**Features de nodo** (`grafo_nodos`, ventana configurable, por defecto 90 días):
flujos entrantes/salientes y contrapartes, ratio pasamanos, transferencias recibidas bajo umbral y desde cuántos
orígenes, compras TC/TD, compras en rubros de alto riesgo, alza de TC en 30 días, dispositivos usados y máximo de RUT
por dispositivo, empresas vinculadas, familiares, familiar de PEP, alertas previas, grado, PageRank de
transferencias y comunidad (Louvain).

**Score heurístico 0–100** con motivos legibles (p.ej. *"Recibe fraccionado bajo umbral desde 30 orígenes"*). Es
explicable a propósito: en la PoC sirve para priorizar visualmente; en producción se reemplaza o complementa con
los modelos del área.

## Escalabilidad: millones de nodos, cientos de millones de relaciones

El diseño separa tres capas, cada una con el cómputo que le corresponde:

| Capa | Qué hace | Cómputo | Cómo escala |
|---|---|---|---|
| **Construcción** (diaria) | Fuentes → eventos, aristas, nodos, índice | Job Spark (Photon) | `modo=incremental`: reprocesa solo desde el mes de (última fecha − `dias_reproceso`) con Delta `replaceWhere`; idempotente |
| **Métricas globales** (diaria) | PageRank ponderado, comunidades | Spark (serverless o cluster) | Iteraciones de joins y agregaciones sobre DataFrames; networkx queda solo para comparar en la PoC |
| **Patrones** (diaria) | Motivos: anillos, mulas, retorno vía filial, empresa de familiar | Spark o GraphFrames | Filtros por arista antes de unir, sin hubs, sobre la ventana del job |
| **Consulta** (interactiva) | Red de un RUT a k saltos | SQL warehouse (+ Lakebase si hace falta) | Ver abajo |

**Capa de consulta: por qué no explota**

* **Tope de vecinos por nodo en el índice** (`max_vecinos_indice`, por defecto 500): `grafo_adyacencia` guarda para
  cada nodo sus vecinos más relevantes (primero estructurales, luego por monto y operaciones). Un comercio con un
  millón de clientes o una empresa con 20 mil trabajadores ocupa como máximo 500 vecinos: ninguna consulta
  interactiva lee millones de filas. Esos nodos quedan marcados (`indice_truncado`) y la app lo avisa.
* **Exclusiones** (`grafo_exclusiones`): cuentas propias del banco, recaudadores, procesadores de nómina, etc. no
  se indexan porque conectan a todos sin aportar a la investigación. La tabla la mantiene el área.
* **Clustering por `node_id`** en el índice: cada salto es una consulta `WHERE node_id IN (...)` que lee pocos archivos.
* **Dos granos temporales** (mes y día) para que el filtro de periodo sea exacto y barato.
* **Límites en la app**: vecinos y comercios por nodo, hubs sin expandir, máximo de nodos, y en la práctica 3 saltos.

**Cómo comprobarlo (notebook 04)**: multiplica los datos sintéticos `factor` veces (los comercios se comparten entre
copias, así que crecen como hubs reales) y ejecuta el mismo código de la app contra el warehouse con varias consultas
simultáneas, sobre RUT al azar y sobre los nodos con más relaciones. Deja p50 y p95 por número de saltos en
`grafo_prueba_carga`. En Free Edition usa `factor=20` (~14 millones de eventos); en el ambiente de desarrollo del banco,
datos reales o `factor` 100–200.

Criterio sugerido para aprobar: 2 saltos con p95 < 5 s y 3 saltos con p95 < 15 s, con 4–5 analistas a la vez. Si no se
cumple: subir el warehouse (Serverless Small/Medium), bajar `max_vecinos_indice`, revisar exclusiones y, como último
paso, servir `grafo_adyacencia` desde **Lakebase** (Postgres con índice por `node_id`), lo que deja cada salto en
milisegundos; en la app solo cambia `backend/datos.py`.

**Auditoría**: cada consulta (usuario, RUT, parámetros, tamaño de la red, tiempo, error) se escribe en
`grafo_auditoria` en lotes cada 15 s, siempre con la identidad de la app. Con `GRAFO_AUTH=usuario` además queda la
traza por persona en `system.query.history`.

## 1. Probar en local (opcional)

```bash
pip install -r requirements-local.txt          # requiere Java 11+ para PySpark
python scripts/ejecutar_local.py               # ~1,5 min: genera datos y construye el grafo en ./datos_locales
cd app && GRAFO_BACKEND=local GRAFO_DATA_DIR=../datos_locales/grafo_pla.db python app.py
# abrir http://localhost:8000  (documentación de la API en /api/docs)
```

## 2. Desplegar en tu Databricks personal

**Opción A: interfaz (más directa para la primera vez)**

1. *Workspace → Create → Git folder* apuntando a este repo, o importa la carpeta completa.
2. Ejecuta `notebooks/01_datos_sinteticos` y luego `notebooks/02_construir_multigrafo` (catálogo `workspace`,
   esquema `grafo_pla`; en Free Edition el catálogo por defecto es `workspace`).
3. *Compute → Apps → Create app → Custom*. En *App resources* agrega el **SQL warehouse** con permiso *Can use* y
   clave `sql-warehouse`. Despliega apuntando a la carpeta `app/`.
4. Copia el *application id* del service principal de la app y ejecútalo en `notebooks/03_permisos_app`.
5. Abre la URL de la app y prueba los casos demo.

**Opción B: bundle (lo que después se repite en el banco)**

```bash
databricks auth login --host https://<tu-workspace>
databricks bundle validate -t personal --var warehouse_id=<id>
databricks bundle deploy   -t personal --var warehouse_id=<id>
databricks bundle run poc_construir_grafo -t personal --var warehouse_id=<id>
databricks bundle run grafo_app -t personal --var warehouse_id=<id>
```

Límites de Free Edition a tener en cuenta: un solo SQL warehouse 2X-Small, hasta 3 apps, y las apps se detienen
solas a las 24 horas (se reinician desde la UI). Free Edition es para uso no comercial: úsalo solo con los datos
sintéticos de este repo.

## 3. Casos demo para la presentación

| Caso | Qué mostrar |
|---|---|
| **Red de mulas** (fraude) | Desde la cuenta colectora: mulas jóvenes con cuentas nuevas, víctimas mayores, dispositivos compartidos y logins de toma de cuenta minutos antes de cada transferencia. Clic en una arista → transacciones con minutos de diferencia. |
| **Dispositivo compartido** (fraude) | Un celular operando 14 RUT abiertos en junio–julio que en noviembre compran fuerte con TC en electrónica y joyería. |
| **Sociedades circulares** (PLA) | PEP → cónyuge/hermano → empresas A→B→C→A con el mismo representante legal de baja renta; fondos externos que circulan y vuelven a la familia. |
| **Pitufeo** (PLA) | 30 personas envían montos justo bajo $5.000.000 al mismo colector, que traspasa todo a la empresa recién creada de su hermano. |

Guion sugerido: elegir el caso, *Ver red*, pasar el cursor por los nodos con borde rojo/naranjo, abrir una arista para
ver la serie diaria, cambiar el periodo a 30 días para mostrar cómo aparece y desaparece el patrón, y exportar CSV/PNG
para el informe.

## 4. Llevarlo al banco

1. **Fuentes**: copiar `fuentes_banco_plantilla.py`, mapear las tablas reales (transferencias, autorizaciones de
   tarjeta, logins con *device fingerprint*, malla societaria, vínculos familiares, clientes, comercios, alertas) y
   usar esa clase en la celda *Fuentes* del notebook 02. Nada más cambia: el contrato está documentado en
   `construccion.Fuentes`.
2. **Bundle**: completar el target `banco` en `databricks.yml` (host, catálogo, grupo de analistas, correo de alertas)
   y cambiar `GRAFO_CATALOGO` en `app/app.yaml`. El job `construir_grafo` queda programado a diario.
3. **Autorización**: pasar a `GRAFO_AUTH: usuario` y habilitar `user_api_scopes: [sql]`. Así cada consulta se ejecuta
   con la identidad del analista, Unity Catalog aplica sus permisos (por ejemplo, máscaras de columna sobre nombres o
   montos) y `system.query.history` deja la traza por persona. La app además escribe `grafo_auditoria`.
4. **Escala**: primera carga con `modo=completo`, luego el job diario en `incremental` con `motor_metricas=spark` y `motor_patrones=spark` (o `graphframes` en el cluster
   clásico que define el target `banco`, validando antes con el notebook 06). Cargar `grafo_exclusiones` con el área y correr el
   notebook 04 sobre datos reales antes de abrir la app a los analistas. Hoy `grafo_adyacencia` se reconstruye
   completa en cada carga (es la que aplica el tope de vecinos); si ese paso pesa demasiado, se puede volver
   incremental por nodo afectado.
5. **Seguridad**: la app solo lee `grafo_*`; todos los valores que llegan al SQL se validan con expresiones regulares
   (RUT, IDs, fechas, tipos), Cytoscape va incluido en la app (no depende de internet) y no hay credenciales en el
   código.

## Siguientes pasos naturales

* Más tipos de nodo y arista: cuentas, IP, direcciones, teléfonos o correos compartidos, beneficiarios recurrentes.
* Reemplazar el score heurístico por modelos (p.ej. GNN o features de grafo en el modelo de fraude existente).
* Guardar "casos" del analista (red + notas) en una tabla para trazabilidad del ROS/UAF.
* Alertas por patrón (ciclos, abanicos de entrada y salida, fraccionamiento) como jobs sobre el mismo grafo.
