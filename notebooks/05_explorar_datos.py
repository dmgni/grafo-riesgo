# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Exploración de los datos y del multigrafo
# MAGIC
# MAGIC Notebook de lectura (no modifica nada) para entender qué se generó y validar que el grafo tiene sentido:
# MAGIC
# MAGIC 1. Inventario de tablas
# MAGIC 2. Tablas fuente (sintéticas o reales)
# MAGIC 3. Casos plantados
# MAGIC 4. El multigrafo: nodos, aristas, grados, hubs, score y motivos
# MAGIC 5. Explorar un RUT: atributos, vecinos en un periodo, transacciones y su red dibujada
# MAGIC
# MAGIC Sirve igual en el banco (secciones 1, 4 y 5): solo cambian catálogo y esquema.

# COMMAND ----------

dbutils.widgets.text("catalogo", "workspace", "Catálogo")
dbutils.widgets.text("esquema", "grafo_pla", "Esquema")
dbutils.widgets.text("rut", "", "RUT o ID a explorar (sección 5)")
dbutils.widgets.text("desde", "", "Desde (yyyy-mm-dd, vacío = todo)")
dbutils.widgets.text("hasta", "", "Hasta (yyyy-mm-dd, vacío = todo)")

# COMMAND ----------

import os
import sys

from pyspark.sql import functions as F

sys.path.append(os.path.abspath("../src"))
from grafo_riesgo.construccion import Destino

CAT, ESQ = dbutils.widgets.get("catalogo"), dbutils.widgets.get("esquema")
D = Destino(CAT or None, ESQ)
T = D.t  # T("clientes") -> catalogo.esquema.clientes


def tabla(nombre):
    return spark.table(T(nombre))


def existe(nombre):
    return D.existe(spark, nombre)

# COMMAND ----------

# MAGIC %md ## 1. Inventario

# COMMAND ----------

FUENTES = ["clientes", "comercios", "transferencias", "compras_tarjeta", "relaciones_societarias",
           "relaciones_familiares", "sesiones_dispositivo", "alertas", "casos_demo"]
GRAFO = ["grafo_nodos", "grafo_aristas", "grafo_adyacencia", "grafo_detalle_eventos", "grafo_exclusiones",
         "grafo_auditoria", "grafo_meta", "grafo_casos_demo"]
inv = [(n, "fuente" if n in FUENTES else "grafo", tabla(n).count() if existe(n) else None) for n in FUENTES + GRAFO]
display(spark.createDataFrame(inv, "tabla string, capa string, filas long"))

# COMMAND ----------

if existe("grafo_meta"):
    display(tabla("grafo_meta"))

# COMMAND ----------

# MAGIC %md ## 2. Tablas fuente
# MAGIC ### Clientes

# COMMAND ----------

if existe("clientes"):
    c = tabla("clientes")
    display(c.groupBy("tipo_persona", "es_cliente", "segmento").count().orderBy(F.desc("count")))
    display(c.where("tipo_persona = 'NATURAL' AND es_cliente")
             .select(F.expr("percentile_approx(renta_estimada, array(0.1, 0.5, 0.9))").alias("renta_p10_p50_p90"),
                     F.sum(F.col("es_pep").cast("int")).alias("pep"),
                     F.sum(F.col("en_lista_restrictiva").cast("int")).alias("lista_restrictiva")))

# COMMAND ----------

# MAGIC %md ### Transferencias: volumen por mes y canal, y distribución de montos

# COMMAND ----------

if existe("transferencias"):
    t = tabla("transferencias")
    display(t.groupBy(F.trunc("fecha_hora", "MM").alias("mes"), "canal")
             .agg(F.count("*").alias("n"), F.sum("monto").alias("monto")).orderBy("mes", "canal"))
    display(t.groupBy("canal").agg(F.count("*").alias("n"),
                                   F.expr("percentile_approx(monto, array(0.5, 0.9, 0.99))").alias("p50_p90_p99"),
                                   F.max("monto").alias("max")))

# COMMAND ----------

# MAGIC %md ### Compras con tarjeta por rubro y riesgo del rubro

# COMMAND ----------

if existe("compras_tarjeta"):
    display(tabla("compras_tarjeta").join(tabla("comercios").select("comercio_id", "rubro", "riesgo_rubro"), "comercio_id")
            .groupBy("tipo_tarjeta", "riesgo_rubro", "rubro")
            .agg(F.count("*").alias("n"), F.sum("monto").alias("monto"), F.countDistinct("rut").alias("clientes"))
            .orderBy("tipo_tarjeta", F.desc("monto")))

# COMMAND ----------

# MAGIC %md ### Dispositivos: ¿cuántos RUT usa cada dispositivo?
# MAGIC Lo normal es 1–2 (personal) y hasta 5 (tablet del hogar). Los valores altos son la señal de los casos de fraude.

# COMMAND ----------

if existe("sesiones_dispositivo"):
    por_disp = tabla("sesiones_dispositivo").groupBy("device_id").agg(F.countDistinct("rut").alias("ruts"))
    display(por_disp.groupBy("ruts").count().orderBy("ruts"))

# COMMAND ----------

# MAGIC %md ### Relaciones estructurales y alertas

# COMMAND ----------

if existe("relaciones_societarias"):
    display(tabla("relaciones_societarias").groupBy("rol").agg(F.count("*").alias("n"),
                                                              F.avg("pct_participacion").alias("pct_prom")))
if existe("relaciones_familiares"):
    display(tabla("relaciones_familiares").groupBy("parentesco").count())
if existe("alertas"):
    display(tabla("alertas").groupBy("tipo", "estado").count())

# COMMAND ----------

# MAGIC %md ## 3. Casos plantados
# MAGIC Para cada caso: descripción, vista sugerida y cómo quedaron sus entidades en el grafo (score y motivos).

# COMMAND ----------

if existe("grafo_casos_demo"):
    casos = tabla("grafo_casos_demo")
    display(casos.select("caso", "tipo", "titulo", "semillas", "tipos_sugeridos", "saltos_sugeridos",
                         "desde_sugerido", "hasta_sugerido", "descripcion"))
    inv_caso = casos.select("caso", F.explode(F.split("involucrados", ",")).alias("node_id"))
    display(inv_caso.join(tabla("grafo_nodos"), "node_id", "left")
            .select("caso", "node_id", "node_type", "label", "score_riesgo", "motivos_riesgo", "trf_in_monto",
                    "trf_out_monto", "ratio_pasamanos", "max_ruts_por_dispositivo", "comunidad")
            .orderBy("caso", F.desc("score_riesgo")))

# COMMAND ----------

# MAGIC %md ## 4. El multigrafo
# MAGIC ### Nodos por tipo, hubs y nodos con índice truncado

# COMMAND ----------

N = tabla("grafo_nodos")
display(N.groupBy("node_type").agg(
    F.count("*").alias("nodos"), F.expr("percentile_approx(grado_total, array(0.5, 0.9, 0.99))").alias("grado_p50_p90_p99"),
    F.max("grado_total").alias("grado_max"), F.sum(F.col("es_hub").cast("int")).alias("hubs"),
    F.sum(F.col("indice_truncado").cast("int")).alias("indice_truncado"),
    F.round(F.avg("score_riesgo"), 1).alias("score_prom")).orderBy(F.desc("nodos")))

# COMMAND ----------

# MAGIC %md ### Distribución de grado (escala logarítmica)
# MAGIC En grafos reales es muy asimétrica: la mayoría tiene pocos vecinos y unos pocos tienen miles (hubs). Por eso la app
# MAGIC limita vecinos por nodo y no expande hubs.

# COMMAND ----------

display(N.where("grado_total > 0")
        .withColumn("tramo_grado", F.pow(F.lit(2), F.floor(F.log2("grado_total"))).cast("long"))
        .groupBy("node_type", "tramo_grado").count().orderBy("node_type", "tramo_grado"))

# COMMAND ----------

display(N.orderBy(F.desc("grado_total")).select("node_id", "node_type", "label", "grado_total", "es_hub",
                                                 "indice_truncado").limit(20))

# COMMAND ----------

# MAGIC %md ### Aristas por tipo y grano
# MAGIC `DIA` y `MES` contienen los mismos eventos con distinto nivel de agregación (no se suman entre sí).

# COMMAND ----------

display(tabla("grafo_aristas").groupBy("edge_type", "grano").agg(
    F.count("*").alias("filas"), F.sum("n_ops").alias("operaciones"), F.sum("monto_total").alias("monto"),
    F.min("fecha_desde").alias("desde"), F.max("fecha_hasta").alias("hasta")).orderBy("edge_type", "grano"))

# COMMAND ----------

# MAGIC %md ### Score de riesgo: distribución y motivos más frecuentes

# COMMAND ----------

display(N.where("node_type IN ('PERSONA', 'EMPRESA', 'DISPOSITIVO')")
        .withColumn("tramo", (F.floor(F.col("score_riesgo") / 10) * 10).cast("int"))
        .groupBy("node_type", "tramo").count().orderBy("node_type", "tramo"))

# COMMAND ----------

display(N.where("motivos_riesgo <> ''")
        .select("node_type", F.explode(F.split("motivos_riesgo", r" \| ")).alias("motivo"))
        .withColumn("motivo", F.regexp_replace("motivo", r"[0-9]+", "N"))  # agrupa 'desde 30 origenes' con 'desde 12'
        .groupBy("node_type", "motivo").count().orderBy(F.desc("count")))

# COMMAND ----------

display(N.where("node_type IN ('PERSONA', 'EMPRESA')").orderBy(F.desc("score_riesgo"))
        .select("node_id", "node_type", "label", "score_riesgo", "motivos_riesgo", "comunidad", "tam_comunidad").limit(30))

# COMMAND ----------

# MAGIC %md ## 5. Explorar un RUT
# MAGIC Completa el widget `rut` (acepta puntos y guion) y, opcionalmente, `desde` / `hasta`. Si lo dejas vacío se usa la
# MAGIC semilla del primer caso demo.

# COMMAND ----------

import re  # noqa: E402

rut = dbutils.widgets.get("rut").strip().upper()
m = re.match(r"^(\d{1,3}(?:\.?\d{3}){1,2})-?([\dK])$", rut)
rut = f"{m.group(1).replace('.', '')}-{m.group(2)}" if m else rut
if not rut and existe("grafo_casos_demo"):
    rut = tabla("grafo_casos_demo").orderBy("caso").first()["semillas"].split(",")[0]
meta = {r["clave"]: r["valor"] for r in tabla("grafo_meta").collect()}
DESDE = dbutils.widgets.get("desde") or meta["fecha_min"]
HASTA = dbutils.widgets.get("hasta") or meta["fecha_max"]
print(f"Explorando {rut} entre {DESDE} y {HASTA}")

# COMMAND ----------

# MAGIC %md ### Atributos y features del nodo (en columnas)

# COMMAND ----------

fila = N.where(F.col("node_id") == rut).first()
assert fila is not None, f"{rut} no existe en grafo_nodos"
display(spark.createDataFrame([(k, None if v is None else str(v)) for k, v in fila.asDict().items()],
                              "atributo string, valor string"))

# COMMAND ----------

# MAGIC %md ### Vecinos en el periodo (misma lógica de la app: meses completos + días de los bordes)

# COMMAND ----------

sys.path.append(os.path.abspath("../app"))
from backend.grafo import _filtro_periodo  # noqa: E402

vecinos = spark.sql(f"""
  SELECT nbr_id, nbr_type, edge_type, subtipo, direccion,
         SUM(n_ops) AS n_ops, SUM(monto_total) AS monto, MIN(fecha_desde) AS desde, MAX(fecha_hasta) AS hasta
  FROM {T('grafo_adyacencia')}
  WHERE node_id = '{rut}' AND ({_filtro_periodo(DESDE, HASTA)})
  GROUP BY ALL ORDER BY monto DESC NULLS LAST""")
display(vecinos)

# COMMAND ----------

# MAGIC %md ### Transacciones del RUT en el periodo (entrantes y salientes)

# COMMAND ----------

display(tabla("grafo_detalle_eventos")
        .where((F.col("src_id") == rut) | (F.col("dst_id") == rut))
        .where(F.col("fecha").between(DESDE, HASTA))
        .withColumn("sentido", F.when(F.col("src_id") == rut, "SALE").otherwise("ENTRA"))
        .select("fecha_hora", "edge_type", "sentido", "src_id", "dst_id", "monto", "canal", "detalle")
        .orderBy(F.desc("fecha_hora")).limit(500))

# COMMAND ----------

# MAGIC %md ### Su red a 1 salto, dibujada
# MAGIC Vista rápida con networkx + matplotlib (la app interactiva es la herramienta para el analista).

# COMMAND ----------

import matplotlib.pyplot as plt  # noqa: E402
import networkx as nx  # noqa: E402

COLOR_ARISTA = {"TRANSFERENCIA": "#2563eb", "COMPRA_TC": "#ea580c", "COMPRA_TD": "#ca8a04", "SOCIETARIA": "#7c3aed",
                "FAMILIAR": "#db2777", "DISPOSITIVO": "#059669"}
COLOR_NODO = {"PERSONA": "#bfdbfe", "EMPRESA": "#ddd6fe", "DISPOSITIVO": "#a7f3d0", "COMERCIO": "#fde68a"}
filas = vecinos.limit(60).collect()
G = nx.MultiDiGraph()
G.add_node(rut, tipo=fila["node_type"])
for r in filas:
    G.add_node(r["nbr_id"], tipo=r["nbr_type"])
    s, d = (rut, r["nbr_id"]) if r["direccion"] == "OUT" else (r["nbr_id"], rut)
    G.add_edge(s, d, tipo=r["edge_type"], monto=r["monto"] or 0)
pos = nx.spring_layout(G, seed=3, k=0.9)
fig, ax = plt.subplots(figsize=(11, 8))
nx.draw_networkx_nodes(G, pos, node_color=[COLOR_NODO.get(G.nodes[n]["tipo"], "#e5e7eb") for n in G],
                       node_size=[900 if n == rut else 350 for n in G], edgecolors="#334155", ax=ax)
for i, (s, d, k, a) in enumerate(G.edges(keys=True, data=True)):
    nx.draw_networkx_edges(G, pos, edgelist=[(s, d)], edge_color=COLOR_ARISTA.get(a["tipo"], "#64748b"),
                           connectionstyle=f"arc3,rad={0.08 * (k if isinstance(k, int) else 0) + 0.05}", arrows=True,
                           width=1 + min(4, (a["monto"] or 0) / 5e6), ax=ax)
nx.draw_networkx_labels(G, pos, font_size=7, ax=ax)
ax.set_title(f"{rut} · {fila['label']} · score {fila['score_riesgo']} · {DESDE} a {HASTA}")
ax.legend(handles=[plt.Line2D([0], [0], color=c, lw=3, label=t) for t, c in COLOR_ARISTA.items()], loc="lower left",
          fontsize=8)
ax.axis("off")
plt.show()
