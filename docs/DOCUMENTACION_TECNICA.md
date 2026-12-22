# Documentación técnica · Multigrafo de riesgo PLA / Fraude

Versión PoC · diciembre 2026

Este documento explica qué se construyó, cómo funciona cada pieza y cómo se adapta al banco. Complementa el
`README.md` (instalación y despliegue).

---

## 1. Visión general

```
 FUENTES                         CONSTRUCCIÓN (Spark, job diario)                 CONSULTA (Databricks App)
 ───────                         ────────────────────────────────                 ─────────────────────────
 transferencias ─┐               ┌─ grafo_detalle_eventos  (1 fila por evento)    FastAPI (Python)
 compras TC/TD  ─┤  Fuentes      ├─ grafo_aristas          (multigrafo agregado)  · /api/red      BFS por saltos
 logins/disp.   ─┼─ (contrato) ──┼─ grafo_nodos            (atributos+features)   · /api/eventos  drill-down
 societarias    ─┤               ├─ grafo_adyacencia       (índice de consulta) ◀─· /api/buscar   por nombre
 familiares     ─┤               ├─ grafo_exclusiones / grafo_auditoria           · /api/meta
 clientes,      ─┘               └─ grafo_meta / grafo_casos_demo                 Cytoscape.js (navegador)
 comercios, alertas
```

Principios de diseño:

1. **Un solo contrato de entrada** (`Fuentes`): todo lo que depende de nombres de tablas y campos del banco vive en
   una clase. El resto del pipeline y la app no cambian.
2. **Construir en batch, consultar con índice**: lo costoso (agregar cientos de millones de eventos, calcular
   features y métricas de red) se hace una vez al día; la app solo lee un índice ordenado por nodo.
3. **Límites explícitos**: tope de vecinos por nodo, hubs sin expandir, máximo de nodos por consulta. Un grafo real
   tiene nodos con miles de conexiones; sin límites, cualquier consulta de 3 saltos devolvería medio país.
4. **Explicable**: el score es por reglas con motivos legibles, pensado para que un analista o un auditor entienda
   por qué un nodo aparece en rojo.

---

## 2. Datos sintéticos (`src/grafo_riesgo/sintetico.py`)

Imitan las tablas fuente de un banco chileno. Todo es ficticio; los RUT tienen dígito verificador válido.

### 2.1 Tablas fuente

| Tabla | Filas aprox. | Campos principales |
|---|---|---|
| `clientes` | 8.100 | rut, tipo_persona (NATURAL/JURIDICA), nombre, es_cliente, fecha_nacimiento (o constitución), fecha_alta, segmento, comuna, region, actividad, renta_estimada, es_pep, en_lista_restrictiva, tiene_tc, tiene_td, empleador |
| `comercios` | 250 | comercio_id, nombre, rubro, mcc, riesgo_rubro (bajo/medio/alto), comuna, region |
| `transferencias` | 138.000 | trx_id, fecha_hora, rut_origen, rut_destino, monto, canal (APP, WEB, NOMINA, TEF), banco_destino, device_id |
| `compras_tarjeta` | 277.000 | trx_id, fecha_hora, rut, tipo_tarjeta (TC/TD), comercio_id, mcc, monto, pais |
| `relaciones_societarias` | 1.700 | rut_socio, rut_empresa, rol (SOCIO, REPRESENTANTE_LEGAL), pct_participacion, fecha_inicio, fecha_fin |
| `relaciones_familiares` | 7.400 | rut_1, rut_2, parentesco (CONYUGE, PADRE_MADRE_HIJO, HERMANO), fuente |
| `sesiones_dispositivo` | 290.000 | sesion_id, fecha_hora, rut, device_id, ip, canal, tipo_dispositivo, sistema_operativo |
| `alertas` | 100 | alerta_id, rut, tipo (FRAUDE/PLA), fecha, estado |
| `casos_demo` | 4 | caso, titulo, tipo, descripcion, semillas, involucrados, vista sugerida (tipos, saltos, desde, hasta) |

Periodo: 1-ene-2026 a 30-nov-2026.

### 2.2 Comportamiento normal (ruido de fondo)

* **Hogares** de 1 a 5 personas: cónyuges, hijos y hermanos → relaciones familiares. El 30% de los hogares
  comparte un dispositivo (tablet), por eso es normal ver dispositivos con 2–5 RUT.
* **Sociedades**: cada empresa tiene 1–3 socios y un representante legal; algunas empresas son socias de otras.
* **Sueldos**: el 70% de las personas en edad laboral recibe una transferencia mensual (canal NOMINA) de su
  empleador; los empleadores siguen una distribución de Pareto (pocas empresas grandes, muchas chicas).
* **Transferencias entre conocidos**: cada persona tiene un círculo (familia + 2–6 contactos de su comuna + 2 al
  azar, a veces un no cliente) y envía en promedio 1,3 transferencias al mes.
* **Pagos entre empresas**: ~1,5 por empresa al mes.
* **Compras**: Poisson de 2,5 (TC) y 3 (TD) por mes; el comercio se elige por popularidad (Pareto), con monto según
  el rubro. El 97% de las compras ocurre en rubros de riesgo bajo.
* **Logins**: ~2 sesiones al mes por dispositivo, solo desde la fecha de alta del cliente.
* **Alertas históricas**: 1,5% de las personas tiene una alerta cerrada sin hallazgo.
* **Listas**: 8 personas al azar quedan en lista restrictiva.

### 2.3 Casos plantados

| Caso | Tipo | Qué se generó | Señales que debe mostrar el grafo |
|---|---|---|---|
| `RED_MULAS` | Fraude | 15 víctimas (>55 años) transfieren 0,8–4 M a 6 mulas (19–24 años, cuentas abiertas en agosto); en 0,5–6 h las mulas reenvían ~93% a 2 colectores, que sacan el dinero a un tercero externo o compran cripto con TD. Mulas y colectores comparten 2 dispositivos; en la mitad de los casos la víctima tuvo un login desde el dispositivo del colector minutos antes (toma de cuenta) | Abanico de entrada en mulas, pasamanos, dispositivos compartidos, compras en rubro de alto riesgo |
| `DISPOSITIVO_COMPARTIDO` | Fraude | 14 RUT con cuentas abiertas en junio–julio, operados desde el mismo celular; uso bajo y luego, en la primera semana de noviembre, compras de 0,4–1,5 M con TC en electrónica y joyería (*bust-out*) | Dispositivo con 14 RUT (score 100), alza abrupta de TC |
| `EMPRESAS_PAPEL` | PLA | PEP → cónyuge y hermano socios de la empresa A; A es dueña de B y C, y C de A (propiedad circular); un testaferro de baja renta es representante legal de las 3 y las opera desde su celular. Terceros externos depositan 40–120 M en A, el dinero circula A→B→C→A cada mes y parte termina en la cónyuge y el hermano | Ciclo societario y transaccional, PEP y familiar de PEP, testaferro, empresa reciente con alto flujo |
| `PITUFEO` | PLA | 30 personas (18 clientes y 12 no clientes) envían 3–6 transferencias cada una, entre 88% y 100% del umbral ($5.000.000), a un colector durante el 1–14 de septiembre; el colector traspasa el total a una empresa constituida en agosto cuyo único socio es su hermano | Fraccionamiento bajo umbral desde muchos orígenes, salida hacia empresa nueva de un familiar |

`a_spark()` convierte cada tabla a Spark con un esquema explícito (`ESQUEMAS_DDL`).

### 2.4 Volumen (`src/grafo_riesgo/escala.py`)

`escalar_sintetico(spark, origen, destino, factor)` multiplica las tablas fuente directamente en Spark: cada copia
*k* recibe IDs con sufijo `_k`; los comercios se comparten (crecen como hubs reales) y un 5% de las
transferencias cruza a la copia siguiente para que el grafo quede conectado. Lo usa el notebook 04.

---

## 3. Los grafos que se construyen

Conceptualmente hay **un multigrafo** (el de la entidad), materializado y "visto" de distintas formas según para qué
se use:

| # | Grafo | Dónde vive | Tipo | Para qué |
|---|---|---|---|---|
| G1 | **Multigrafo de riesgo** | `grafo_nodos` + `grafo_aristas` | Dirigido, con propiedades, temporal, varias aristas por par de nodos | Fuente de verdad del grafo |
| G2 | **Índice de adyacencia** | `grafo_adyacencia` | G1 en ambos sentidos, con tope de vecinos por nodo y sin nodos excluidos | Consultas interactivas de la app |
| G3 | Grafo de transferencias | Tablas temporales del job (`tmp_grafo_pr_*`) | Dirigido y ponderado por monto histórico, solo `TRANSFERENCIA` | PageRank ponderado |
| G4 | Grafo de relaciones sin compras | Tablas temporales del job (`tmp_grafo_lp_*`) | No dirigido, peso = n° de tipos de relación del par | Comunidades (Label Propagation ponderado) |
| G7 | Grafo para motivos | DataFrames del job | Nodos sin hubs ni exclusiones; aristas de la ventana por par (`PAR`) o por día (`DIA`), familiares en ambos sentidos | Búsqueda de patrones (sección 13) |
| G5 | **Subgrafo de consulta** | `networkx.MultiDiGraph` en la app, por cada consulta | Subgrafo de G2 alrededor de las semillas, en el periodo y tipos elegidos | Lo que ve el analista; métricas locales |
| G6 | Ego-red | Notebook 05 | Vecinos a 1 salto de un RUT | Exploración rápida en notebook |

### 3.1 Nodos

| Tipo | ID | Origen |
|---|---|---|
| `PERSONA` | RUT normalizado `NNNNNNNN-D` | clientes (y contrapartes no clientes) |
| `EMPRESA` | RUT `NNNNNNNN-D` (≥ 50 millones) | clientes jurídicos |
| `DISPOSITIVO` | `DEV-…` | logins |
| `COMERCIO` | `COM-…` | compras |

### 3.2 Aristas

| Tipo | Dirección | Grano | Atributos |
|---|---|---|---|
| `TRANSFERENCIA` | ordenante → beneficiario | DIA y MES | n_ops, monto_total, monto_max, fecha_desde, fecha_hasta |
| `COMPRA_TC` / `COMPRA_TD` | titular → comercio | DIA y MES | ídem |
| `DISPOSITIVO` | RUT → dispositivo | DIA y MES | n_ops (= sesiones), fechas |
| `SOCIETARIA` | socio → sociedad | ESTATICO | subtipo = rol; attrs: rol, pct_participacion; vigencia |
| `FAMILIAR` | no dirigida (src < dst) | ESTATICO | subtipo = parentesco; attrs: parentesco, fuente |

**Por qué dos granos.** Las relaciones transaccionales se guardan agregadas por día y por mes. Para un periodo
cualquiera, la app lee los **meses completos** desde las filas `MES` y solo los **días de los meses de los bordes**
desde las filas `DIA` (`_filtro_periodo`). Así el filtro es exacto al día y lee hasta ~30 veces menos filas. Las filas
`DIA` y `MES` contienen los mismos eventos: nunca se suman entre sí.

### 3.3 Tablas resultantes (esquema)

**`grafo_detalle_eventos`** · clustering `(src_id, dst_id)`
`src_id, dst_id, edge_type, fecha, fecha_hora, monto, canal, detalle (json)`

**`grafo_aristas`** · clustering `(src_id, dst_id)`
`src_id, dst_id, edge_type, subtipo, grano, periodo, fecha_desde, fecha_hasta, n_ops, monto_total, monto_max, attrs (json), dirigida`

**`grafo_adyacencia`** · clustering `(node_id)`
`node_id, nbr_id, direccion (OUT/IN), src_id, dst_id, edge_type, subtipo, dirigida, grano, periodo, fecha_desde, fecha_hasta, n_ops, monto_total, monto_max, attrs, nbr_type, nbr_grado`

**`grafo_nodos`** · clustering `(node_id)`: ver sección 4.

**`grafo_exclusiones`**: `node_id, motivo, fecha_alta` (la mantiene el área).

**`grafo_patrones`**: `id_hallazgo, patron, titulo, tipo, descripcion, nodo_principal, nodos (array), n_nodos, monto, fecha_desde, fecha_hasta, detalle (json), fecha_deteccion, ventana_dias`.

**`grafo_patrones_nodos`** · clustering `(node_id)`: `node_id, id_hallazgo, patron, titulo, tipo, rol (principal/participante)`.

**`grafo_auditoria`**: `ts, usuario, accion (RED/EXPANDIR/EVENTOS), ids, parametros (json), n_nodos, n_aristas, ms, ok, error`.

**`grafo_meta`**: clave/valor (fecha_min, fecha_max, ventana_dias, umbrales, colores por tipo de arista).

---

## 4. Atributos y features de nodo (`grafo_nodos`)

**Importante:** las features se calculan en el job diario con una **ventana fija** (`ventana_dias`, por defecto 90)
que termina en `fecha_ref` (por defecto la última fecha con datos). **No dependen del periodo que el analista elige en
la app** (ver sección 6).

| Grupo | Columna | Definición |
|---|---|---|
| Identificación | node_type, label, rut, es_cliente, segmento, comuna, region, actividad, renta_estimada, edad, antiguedad_empresa_meses, antiguedad_cliente_meses, rubro, mcc, riesgo_rubro | Atributos de la fuente (edad y antigüedades calculadas a `fecha_ref`) |
| Listas | es_pep, en_lista_restrictiva, familiar_de_pep | Fuente; familiar_de_pep = tiene arista FAMILIAR con un PEP |
| Alertas | n_alertas_fraude, n_alertas_pla, alerta_abierta | Histórico de alertas |
| Transferencias (ventana) | trf_out_n, trf_out_monto, trf_out_contrapartes, trf_in_n, trf_in_monto, trf_in_contrapartes | Conteo, suma y destinatarios/ordenantes distintos |
| Pasamanos (ventana) | ratio_pasamanos | min(entrada, salida) / max(entrada, salida); cercano a 1 = sale lo que entra |
| Fraccionamiento (ventana) | trf_in_bajo_umbral_n, trf_in_bajo_umbral_origenes | Transferencias recibidas con monto entre 88% y 100% del umbral, y desde cuántos ordenantes distintos |
| Compras (ventana) | compras_tc_n, compras_tc_monto, compras_td_n, compras_td_monto, compras_alto_riesgo_monto, compras_tc_monto_30d | Por tipo de tarjeta; en rubros de riesgo alto; TC de los últimos 30 días |
| Comercio (ventana) | comercio_clientes_ventana, comercio_ventas_ventana | Clientes distintos y ventas |
| Dispositivo (histórico) | dispositivo_n_ruts, dispositivo_n_sesiones, dispositivo_primer_uso, dispositivo_ultimo_uso, dispositivo_n_ips, dispositivo_tipo, dispositivo_so | Para nodos DISPOSITIVO |
| Dispositivo (histórico) | n_dispositivos, max_ruts_por_dispositivo | Para personas/empresas: cuántos usa y el máximo de RUT que comparten alguno de ellos |
| Estructura | n_empresas_vinculadas, n_socios_y_rep, n_familiares | Aristas SOCIETARIA salientes/entrantes y FAMILIAR |
| Red | grado_total, es_hub, indice_truncado | Vecinos distintos (todos los tipos, histórico); hub si grado > `hub_grado`; truncado si grado > `max_vecinos_indice` |
| Red (job) | pagerank_trf, comunidad, tam_comunidad | PageRank ponderado del grafo G3 (1 = promedio); comunidad del grafo G4 (0 = la más grande) |
| Score | score_riesgo, motivos_riesgo | Sección 5 |
| Metadatos | fecha_ref_features, ventana_dias | Para saber a qué fecha corresponden |

---

## 5. Score de riesgo (`agregar_score`)

Suma de puntos por regla, tope 100. Cada regla que se cumple agrega su motivo a `motivos_riesgo` (separados por
` | `). Umbrales configurables en el notebook 02 (`umbral_fraccionamiento`) o en el código.

**Personas y empresas**

| Regla | Condición | Puntos |
|---|---|---|
| Lista restrictiva | en_lista_restrictiva | 30 |
| PEP | es_pep | 15 |
| Familiar de PEP | familiar_de_pep | 10 |
| Alertas previas | n_alertas_fraude + n_alertas_pla > 0 | 15 |
| Pasamanos | ratio_pasamanos ≥ 0,8 y trf_in_monto ≥ $2 M | 20 |
| Cuenta nueva con alto flujo | antiguedad_cliente_meses < 6 y trf_in_monto ≥ $3 M | 15 |
| Fraccionamiento | trf_in_bajo_umbral_origenes ≥ 5 | 25 |
| Dispositivo compartido | max_ruts_por_dispositivo ≥ 6 | 25 |
| Dispositivo compartido (hogar) | max_ruts_por_dispositivo entre 4 y 5 | 10 |
| Alza abrupta TC | compras TC 30 d ≥ $1 M y ≥ 3 veces el promedio mensual de los 60 días previos | 20 |
| Rubros de alto riesgo | compras_alto_riesgo_monto ≥ $1 M | 10 |
| Empresa reciente con alto flujo | empresa con < 30 meses y trf_in_monto ≥ $50 M | 15 |
| Posible testaferro | persona vinculada a ≥ 3 empresas con renta < $700 mil | 20 |

**Dispositivos**: usado por ≥ 6 RUT → min(100, 8 × n_ruts + 20); por 4–5 RUT → 25.
**Comercios**: rubro de riesgo alto → 40; medio → 15.

En la app: borde rojo si score ≥ 60, naranja si 30–59.

### 5.1 Score del periodo (calculado por la app)

Para los nodos dibujados, la app recalcula en el momento los indicadores que dependen del periodo elegido y aplica las
**mismas reglas** (`_score_periodo` en `app/backend/grafo.py`):

| Indicador del periodo | Cómo se obtiene |
|---|---|
| p_trf_in_n / monto / contrapartes, p_trf_out_* | Suma de `grafo_adyacencia` en el periodo (meses completos + días de bordes) |
| p_ratio_pasamanos | min(entrada, salida) / max(entrada, salida) del periodo |
| p_bajo_umbral_n / p_bajo_umbral_origenes | `grafo_detalle_eventos`: transferencias recibidas entre 88% y 100% del umbral en el periodo |
| p_compras_tc_monto, p_compras_td_monto | Suma de compras del periodo |
| p_dispositivo_n_ruts | RUT distintos que usaron el dispositivo en el periodo |

Reglas que usan el periodo: pasamanos, cuenta nueva con alto flujo, fraccionamiento, empresa reciente con alto flujo y
(para dispositivos) RUT por dispositivo. Reglas estáticas que se mantienen: lista restrictiva, PEP, familiar de PEP,
alertas, dispositivo compartido (histórico) y testaferro. No se incluyen en el score del periodo: alza abrupta de TC
y compras en rubros de alto riesgo.

* Los umbrales absolutos (por ejemplo, $2 M de entrada para pasamanos) son los mismos que en la ventana de 90 días;
  en periodos muy cortos o muy largos conviene interpretarlos con criterio.
* Para nodos con `indice_truncado` los flujos se suman sobre sus vecinos principales: el valor es **parcial** y la app
  lo indica.
* Cuesta 2 consultas adicionales por red.
* El selector **"Color: score 90 d / score periodo"** de la barra de herramientas define cuál colorea los bordes y cuál
  usa el filtro "Score ≥".

> El score es **heurístico y explicable**: sirve para priorizar visualmente en la PoC. No está calibrado. En el banco
> se reemplaza o complementa con modelos (por ejemplo, los de fraude existentes usando features de grafo).

---

## 6. ¿Qué cambia al mover el periodo en la app?

| Elemento | ¿Cambia con el periodo? | Por qué |
|---|---|---|
| Qué aristas aparecen | **Sí** | Solo relaciones con actividad en el rango (las estructurales según su vigencia) |
| Montos y n° de operaciones de cada arista | **Sí** | Se suman los meses completos y los días de los bordes del rango, exacto al día |
| Qué vecinos se muestran (top por nodo) | **Sí** | El ranking por monto se calcula sobre el periodo |
| Detalle de transacciones y gráfico diario de una arista | **Sí** | Se filtran por el rango |
| Métricas "en esta vista" (sub_grado, sub_intermediacion, sub_trf_in, sub_trf_out) | **Sí** | Se calculan sobre el subgrafo dibujado |
| Features del nodo (trf_in_monto, ratio_pasamanos, etc.) | **No** | Ventana fija de 90 días calculada en el job diario |
| score_riesgo y motivos | **No** | Dependen de las features anteriores |
| Indicadores del periodo (p_*) y **score del periodo** | **Sí** | La app los recalcula para los nodos visibles (sección 5.1) |
| Patrones detectados | **No** | Los calcula el job sobre su ventana (90 días); la app los muestra |
| PageRank, comunidad, grado_total | **No** | Calculados sobre todo el histórico |

En la interfaz, las features con ventana fija se rotulan con la ventana (por ejemplo, "Trf. entrantes 90d").

---

## 7. Referencia de funciones

### 7.1 `src/grafo_riesgo/construccion.py` (pipeline)

| Función / clase | Qué hace |
|---|---|
| `TIPOS_ARISTA` | Catálogo de tipos de arista: dirigida, transaccional, color, descripción |
| `Destino` | Dónde se escribe (catálogo.esquema). `t()` nombre completo, `preparar()` crea el esquema, `escribir()` crea la tabla (con *liquid clustering* y `OPTIMIZE` en Databricks), `existe()`, `reemplazar()` (carga incremental con Delta `replaceWhere`) |
| `Fuentes` | **Contrato de entrada**: `eventos(desde)`, `relaciones()`, `clientes()`, `comercios()`, `alertas()` con columnas fijas |
| `FuentesSinteticas` | Implementación del contrato sobre las tablas sintéticas |
| `construir_aristas(spark, D, fuentes, modo, dias_reproceso)` | Escribe `grafo_detalle_eventos` y `grafo_aristas` (granos DIA, MES, ESTATICO). En modo incremental reprocesa desde el inicio del mes de (última fecha − días) |
| `construir_nodos(...)` | Universo de nodos, atributos, features de la ventana, métricas de red y score → `grafo_nodos` |
| `agregar_score(nodos)` | Reglas de la sección 5 |
| `metricas_red(spark, A, motor, D)` | PageRank y comunidades. `spark` (por defecto): PageRank ponderado por monto (30 iteraciones de potencias) y Label Propagation ponderado (8 iteraciones), con DataFrames; corre en serverless y escala. `networkx` (driver, solo PoC, Louvain), `graphframes` (sin pesos), `ninguno` |
| `limpiar_temporales()` | Borra las tablas `tmp_grafo_*` que usan las iteraciones |
| `construir_adyacencia(spark, D, max_vecinos_indice)` | Índice G2: ambos sentidos, top-K vecinos por nodo (estructurales primero, luego monto), sin exclusiones, con tipo y grado del vecino |
| `preparar_tablas_auxiliares()` | Crea `grafo_exclusiones` y `grafo_auditoria` si no existen |
| `escribir_meta()` | `grafo_meta` y `grafo_casos_demo` |
| `pipeline_completo(...)` | Orquesta todo lo anterior. Parámetros: modo, dias_reproceso, ventana_dias, umbral_fraccionamiento, hub_grado, max_vecinos_indice, motor_metricas, fecha_ref |

### 7.2 Otros módulos

| Archivo | Contenido |
|---|---|
| `sintetico.py` | `ConfigSintetico` (tamaños, fechas, umbral, semilla), `GeneradorSintetico` (población, actividad normal, 4 casos), `generar()`, `ESQUEMAS_DDL`, `a_spark()`, utilidades de RUT (`dv_rut`, `fmt_rut`) |
| `escala.py` | `escalar_sintetico()` para pruebas de volumen |
| `patrones.py` | `PATRONES` (catálogo), `parsear()`, `encontrar()` (motor de motivos spark o graphframes, mismo formato de salida), `grafo_motivos()` (grafo G7), `detectar_patrones()` (escribe `grafo_patrones` y `grafo_patrones_nodos`) |
| `fuentes_banco_plantilla.py` | `FuentesBanco`: plantilla SQL con marcadores `<<…>>` para mapear las tablas reales |

### 7.3 App (`app/`)

| Archivo | Contenido |
|---|---|
| `app.yaml` | Comando de inicio y variables (warehouse, catálogo, esquema, modo de autorización, límites) |
| `app.py` | FastAPI: `/api/meta`, `/api/red`, `/api/eventos`, `/api/buscar`, `/api/salud`, archivos estáticos; registra auditoría |
| `backend/config.py` | Lee las variables de entorno |
| `backend/datos.py` | `DatabricksRepo` (SQL warehouse con pool de conexiones; identidad de la app o del usuario), `LocalRepo` (DuckDB), `StatementRepo` (Statement Execution API, para el notebook 04), `Auditor` (escritura en lotes) |
| `backend/grafo.py` | `normalizar_ids` (RUT con o sin puntos/guion), `_sql_vecindario` (consulta de un salto), `_filtro_periodo` (meses completos + días de bordes), `explorar` (BFS), `_indicadores_periodo` y `_score_periodo` (sección 5.1), `_patrones_de` (patrones de los nodos visibles), `_armar_multigrafo` (G5 + métricas locales), `eventos`, `buscar`, `meta` (incluye la lista de hallazgos) |
| `static/index.html`, `styles.css`, `app.js` | Interfaz: búsqueda, casos demo, patrones detectados, saltos, periodo, tipos, opciones avanzadas, marcar RUT, color por score 90 d o del periodo, resaltar patrones, tooltips, panel de detalle, drill-down, exportación |
| `static/vendor/cytoscape.min.js` | Librería de visualización incluida en la app (no depende de internet) |

### 7.4 Algoritmo de `explorar()` (lo que pasa al presionar "Ver red")

1. Normaliza y valida los IDs (`12.345.678-9` → `12345678-9`); busca las semillas en `grafo_nodos` e informa las
   que no existen.
2. Para cada salto *h* = 1…*saltos*:
   * decide qué nodos de la frontera se expanden: las semillas siempre; el resto solo si no es hub (grado ≤
     `hub_grado`) ni comercio (salvo que se active "expandir a través de comercios");
   * ejecuta **una** consulta a `grafo_adyacencia` (`_sql_vecindario`): filtra por nodos, tipos y periodo; suma por
     (nodo, vecino, tipo); ordena los vecinos de cada nodo (estructurales primero, luego monto y operaciones) y se
     queda con los `max_vecinos` primeros y como máximo `max_comercios` comercios;
   * agrega los vecinos nuevos hasta `max_nodos` (si se alcanza, marca la red como recortada).
3. Una consulta final trae las aristas entre los nodos ya visibles (para que se vean anillos y ciclos), sin
   agregar aristas extra a los hubs.
4. Lee los atributos de todos los nodos desde `grafo_nodos`, calcula sus indicadores y score del periodo (2 consultas)
   y busca en qué patrones participan (1 consulta).
5. Arma un `networkx.MultiDiGraph`, calcula grado, intermediación y flujos dentro de la vista, y lo serializa a
   Cytoscape.
6. Devuelve estadísticas: nodos, aristas, semillas, no encontrados, truncado, hubs no expandidos, consultas, ms.

Expandir un nodo (doble clic) es la misma función con 1 salto, pasando los nodos ya dibujados como contexto.

---

## 8. Adaptar a las fuentes del banco

Solo se implementa una clase que cumpla el contrato `Fuentes`. Partir de `fuentes_banco_plantilla.py`:

1. Copiar el archivo (por ejemplo `fuentes_banco.py`) y reemplazar cada `<<marcador>>` por la tabla o columna real.
   Cada método devuelve un DataFrame con **exactamente** estas columnas:

   | Método | Columnas |
   |---|---|
   | `eventos(desde)` | src_id, dst_id, edge_type, subtipo, fecha_hora, monto, canal, detalle (json) |
   | `relaciones()` | src_id, dst_id, edge_type, subtipo, fecha_desde, fecha_hasta, attrs (json) |
   | `clientes()` | rut, tipo_persona, nombre, es_cliente, fecha_nacimiento, fecha_alta, segmento, comuna, region, actividad, renta_estimada, es_pep, en_lista_restrictiva |
   | `comercios()` | comercio_id, nombre, rubro, mcc, riesgo_rubro, comuna, region |
   | `alertas()` | rut, tipo, estado |

2. Reglas: RUT normalizado `NNNNNNNN-D` (sin puntos, DV en mayúscula); prefijos `DEV-` y `COM-` para dispositivos y
   comercios; filtrar `desde` sobre la columna de partición de cada fuente para que la carga incremental lea poco.
3. Validar cada método por separado en un notebook (`display(FuentesBanco(spark, ...).eventos('2026-11-01'))`),
   revisando nulos en src/dst, RUT mal formados y duplicados.
4. En la celda *Fuentes* del notebook 02: `fuentes = FuentesBanco(spark, cat_fuente="…")`.
5. Primera carga en modo `completo`; luego job diario en `incremental`.

Si un dato no existe en el banco (por ejemplo, `renta_estimada`), devolver `NULL` con el tipo correcto
(`CAST(NULL AS DOUBLE) AS renta_estimada`): las reglas que lo usan simplemente no se activan.

---

## 9. Agregar características

**Una feature de nodo nueva** (ejemplo: transferencias nocturnas en la ventana):

1. En `construir_nodos`, crear la agregación y unirla a `nodos`:
   ```python
   f_noche = trf.where(F.hour("fecha_hora").between(0, 5)).groupBy(F.col("src_id").alias("node_id")) \
                .agg(F.count("*").alias("trf_out_nocturnas_n"))
   ```
   y agregar `f_noche` a la lista de joins y `"trf_out_nocturnas_n"` a la lista `ceros`.
2. (Opcional) Usarla en el score: agregar una tupla `(condición, puntos, motivo)` a `reglas` en `agregar_score`.
3. Mostrarla en la app: en `app/static/app.js`, agregar la etiqueta en `ETIQUETAS` y la clave en el grupo que
   corresponda de `GRUPOS` (y en `htmlNodo` si se quiere en el tooltip). No hay que tocar el backend: la app envía
   todas las columnas de `grafo_nodos`.

**Un tipo de relación nuevo** (ejemplo: teléfono o correo compartido, cuenta destino externa):

1. Agregarlo a `TIPOS_ARISTA` (dirigida, transaccional, color, descripción).
2. Emitirlo desde `Fuentes.eventos()` (si tiene fecha y monto) o `Fuentes.relaciones()` (si es estructural).
3. Si introduce un tipo de nodo nuevo, darle un prefijo de ID (por ejemplo `TEL-`) y asignar su `node_type` en
   `construir_nodos` (en el `coalesce` de `node_type`).
4. En la app: agregarlo a `TIPOS` en `backend/grafo.py`, a `TIPO_ARISTA_DEF` en `app.js` (y a `TIPO_NODO` si hay
   nodo nuevo).

---

## 10. Ambientes y producción

* **Databricks Apps** es un servicio administrado de disponibilidad general (GA) que corre dentro del workspace:
  autenticación SSO, solo usuarios del workspace, permisos por app, integración con Unity Catalog.
* **Separación de ambientes**: cada ambiente (desarrollo, QA, producción) tiene su propia app desplegada en el
  workspace de ese ambiente, apuntando a su propio catálogo (`GRAFO_CATALOGO`). El bundle (`databricks.yml`) define un
  *target* por ambiente; el paso a producción es `databricks bundle deploy -t <ambiente>` desde el pipeline de CI/CD
  del banco, no un despliegue manual.
* **Datos**: el job escribe las tablas `grafo_*` en el catálogo del ambiente; la app solo lee esas tablas (y escribe
  `grafo_auditoria`).
* **Identidad**: en producción usar `GRAFO_AUTH=usuario` (cada analista consulta con sus permisos de Unity Catalog);
  el job corre con un service principal de despliegue.
* **Operación**: monitorear el job diario (alertas por correo en el bundle), el tamaño de cómputo de la app y el
  warehouse; revisar `grafo_auditoria` y `system.query.history`.

---

## 11. Nivel cuenta vs nivel RUT

Hoy las transferencias se modelan entre **RUT** (titulares). Llevarlo a cuentas tiene ventajas y costos:

| A favor | En contra |
|---|---|
| Distingue cuentas de un mismo cliente (la cuenta "mula" puede ser una sola) | 2–3 veces más nodos y aristas |
| Cuentas destino en otros bancos como nodos: una misma cuenta externa que recibe de muchas víctimas aparece aunque cambie el RUT declarado | Una relación RUT→RUT pasa a ser RUT→cuenta→cuenta→RUT: 3 saltos por relación, la red se vuelve más difícil de leer |
| Cuentas compartidas (cotitulares, apoderados) | Más tablas que mapear y mantener |

**Recomendación**: mantener el RUT como vista principal y agregar cuentas como capa selectiva: nodos `CUENTA` solo para
cuentas externas de destino y cuentas con más de un titular o apoderado, con aristas `TITULAR_DE` /
`APODERADO_DE`, y el número de cuenta como atributo de las transferencias para el drill-down.

---

## 12. Limitaciones conocidas de la PoC

* El score no está calibrado ni validado contra casos reales.
* Las features del job usan una ventana fija; la app recalcula un subconjunto para el periodo (score del periodo),
  no todas.
* Los patrones se detectan sobre la ventana del job (90 días), no sobre el periodo elegido en la app.
* Label Propagation produce comunidades más numerosas y chicas que Louvain (en la PoC: ~3.000 frente a ~60).
* `grafo_adyacencia` se reconstruye completa en cada carga.
* El motor `graphframes` (métricas y patrones) no se ha ejecutado aún en Databricks; el motor `spark` sí se probó en
  local y es el recomendado.
* La identidad de la app (service principal) es la usada por defecto; la autorización por usuario está implementada
  pero no probada en Databricks.
* Free Edition: un warehouse 2X-Small, apps que se detienen a las 24 h y uso no comercial.

---

## 13. Búsqueda de patrones (motivos)

`src/grafo_riesgo/patrones.py` busca estructuras completas en el grafo, con la misma sintaxis de motivos de GraphFrames:
`(a)-[e1]->(b); (b)-[e2]->(c)`. Corre como último paso del job diario y también desde el notebook 06.

### 13.1 Cómo funciona

1. `grafo_motivos()` arma el grafo de trabajo (G7) sobre la ventana del job: excluye nodos con grado > 1.000 (hubs) y
   los de `grafo_exclusiones`, agrega las aristas por par (`PAR`) o deja el detalle diario (`DIA`) para patrones con
   secuencia temporal, y duplica las familiares en ambos sentidos.
2. `encontrar()` resuelve el motivo:
   * `spark`: filtra cada arista con su condición y luego las une (*joins*) por los nodos compartidos. Corre en
     serverless.
   * `graphframes`: `GraphFrame(V, E).find(motivo)` y luego los filtros. Requiere cluster con Runtime ML.
   Ambos devuelven una columna struct por nodo y arista (`a.id`, `e1.monto_total`…), así que los filtros son los mismos.
3. `_hallazgos()` convierte cada aparición en un hallazgo (nodos, monto, fechas, detalle) con un `id_hallazgo` estable
   (hash del patrón y sus nodos) y quita duplicados.

### 13.2 Catálogo

| Patrón | Tipo | Motivo | Condiciones |
|---|---|---|---|
| `ANILLO_TRANSFERENCIAS` | PLA | `(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)` | Las 3 son transferencias ≥ $10 M en la ventana; se cuenta una sola rotación |
| `MULA_REENVIO` | Fraude | `(v)-[e1]->(m); (m)-[e2]->(c)` (grano día) | e1 ≥ $500 mil; e2 el mismo día o el siguiente y ≥ 80% de e1; m con < 6 meses de cliente; se agrupa por m y se exigen ≥ 3 orígenes distintos |
| `RETORNO_SOCIO_FILIAL` | PLA | `(s)-[e1]->(a); (a)-[e2]->(b); (b)-[e3]->(s)` | s socio de a, a socia de b, y b transfiere ≥ $1 M a s |
| `TRF_EMPRESA_FAMILIAR` | PLA | `(x)-[e1]->(emp); (h)-[e2]->(emp); (x)-[e3]->(h)` | x transfiere ≥ $5 M a una empresa donde su familiar h es socio o representante |

Resultado en los datos sintéticos: 7 hallazgos, todos dentro de los casos plantados (anillo y retorno vía filial en
sociedades circulares, empresa de familiar en pitufeo y 3 de las 6 mulas, las que recibieron de 3 o más víctimas).

### 13.3 Agregar un patrón

Agregar un diccionario a `PATRONES` con: `codigo`, `tipo`, `titulo`, `descripcion`, `motivo`, `grano` (`PAR` o
`DIA`), `aristas` (condición SQL por arista, sin prefijo), `filtro` (condición global con prefijos), `principal`,
`nodos` y `transaccionales` (aristas con monto y fechas). Para patrones de "uno con muchos" usar `agrupar`
(ver `MULA_REENVIO`). Probarlo antes en el laboratorio del notebook 06.

### 13.4 En la app

* Selector **"Patrones detectados"**: elegir un hallazgo carga su nodo principal como semilla, marca todos sus nodos,
  pone 1 salto, todos los tipos y el periodo del hallazgo.
* Los nodos que participan en algún patrón lo muestran en el tooltip y en el panel (con enlace para abrir el hallazgo).
* Casilla **"Patrones"** en la barra: destaca en morado los nodos que participan en algún patrón.

### 13.5 Escala

Los motivos son cadenas de *joins*: el costo crece con el número de aristas que sobreviven a los filtros. Por eso los
filtros por arista se aplican antes de unir, se excluyen hubs y se usa la ventana del job. Patrones de 4 o más aristas
o con condiciones poco selectivas deben probarse primero sobre volumen (notebook 04 con factor alto).
