# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Búsqueda de patrones (motivos)
# MAGIC
# MAGIC Un **motivo** describe una estructura del grafo con la sintaxis de GraphFrames, por ejemplo un anillo:
# MAGIC `(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)`. El job diario (notebook 02) ejecuta el catálogo `PATRONES` de
# MAGIC `src/grafo_riesgo/patrones.py` y deja los hallazgos en `grafo_patrones`; la app los lista en *Patrones detectados*.
# MAGIC
# MAGIC Este notebook sirve para:
# MAGIC 1. Revisar los hallazgos por patrón y validar contra los casos plantados
# MAGIC 2. Ver el detalle de un hallazgo
# MAGIC 3. Entender el catálogo (motivo + filtros de cada patrón)
# MAGIC 4. **Laboratorio**: probar un motivo nuevo antes de agregarlo al catálogo
# MAGIC 5. Volver a ejecutar la detección con otro motor (`spark` o `graphframes`) y comparar
# MAGIC
# MAGIC `spark` corre en serverless; `graphframes` necesita un cluster clásico con Databricks Runtime ML.

# COMMAND ----------

dbutils.widgets.text("catalogo", "workspace", "Catálogo")
dbutils.widgets.text("esquema", "grafo_pla", "Esquema")
dbutils.widgets.dropdown("motor", "spark", ["spark", "graphframes"], "Motor")
dbutils.widgets.text("ventana_dias", "90", "Ventana (días)")
dbutils.widgets.text("id_hallazgo", "", "ID de hallazgo a revisar (sección 2)")
dbutils.widgets.text("lab_motivo", "(a)-[e1]->(d); (b)-[e2]->(d); (a)-[e3]->(b)", "Laboratorio: motivo")
dbutils.widgets.text("lab_aristas", "e1: edge_type = 'DISPOSITIVO'; e2: edge_type = 'DISPOSITIVO'; e3: edge_type = 'TRANSFERENCIA' AND monto_total >= 500000",
                     "Laboratorio: filtros por arista")
dbutils.widgets.text("lab_filtro", "a.id <> b.id AND a.node_type = 'PERSONA' AND b.node_type = 'PERSONA'", "Laboratorio: filtro global")
dbutils.widgets.dropdown("lab_grano", "PAR", ["PAR", "DIA"], "Laboratorio: grano de aristas")

# COMMAND ----------

import os
import sys

from pyspark.sql import functions as F

sys.path.append(os.path.abspath("../src"))
from grafo_riesgo.construccion import Destino
from grafo_riesgo.patrones import PATRONES, detectar_patrones, encontrar, grafo_motivos

CAT, ESQ = dbutils.widgets.get("catalogo"), dbutils.widgets.get("esquema")
D = Destino(CAT or None, ESQ)
MOTOR = dbutils.widgets.get("motor")
VENTANA = int(dbutils.widgets.get("ventana_dias"))
meta = {r["clave"]: r["valor"] for r in spark.table(D.t("grafo_meta")).collect()}
FECHA_REF = meta["fecha_max"]
P = spark.table(D.t("grafo_patrones"))

# COMMAND ----------

# MAGIC %md ## 1. Hallazgos por patrón

# COMMAND ----------

display(P.groupBy("tipo", "patron", "titulo").agg(F.count("*").alias("hallazgos"), F.sum("monto").alias("monto_total"),
                                                  F.avg("n_nodos").alias("nodos_prom"), F.max("fecha_deteccion").alias("detectado"))
        .orderBy("tipo", "patron"))

# COMMAND ----------

display(P.select("id_hallazgo", "patron", "nodo_principal", "n_nodos", "monto", "fecha_desde", "fecha_hasta", "nodos")
        .orderBy("patron", F.desc("monto")))

# COMMAND ----------

# MAGIC %md ### Validación contra los casos plantados (solo datos sintéticos)
# MAGIC Un hallazgo "acierta" si todos sus nodos pertenecen a un caso plantado. Los hallazgos que no calzan con ningún caso
# MAGIC son falsos positivos del patrón (o estructuras reales que el generador produjo por azar).

# COMMAND ----------

if D.existe(spark, "grafo_casos_demo"):
    casos = spark.table(D.t("grafo_casos_demo")).select("caso", F.split("involucrados", ",").alias("inv"))
    val = (P.crossJoin(casos).withColumn("calza", F.size(F.array_except("nodos", "inv")) == 0)
           .groupBy("id_hallazgo", "patron", "nodo_principal")
           .agg(F.max(F.when(F.col("calza"), F.col("caso"))).alias("caso_plantado")))
    display(val.groupBy("patron").agg(F.count("*").alias("hallazgos"),
                                      F.sum(F.col("caso_plantado").isNotNull().cast("int")).alias("en_caso_plantado")))
    display(val.orderBy("patron"))

# COMMAND ----------

# MAGIC %md ## 2. Detalle de un hallazgo
# MAGIC Completa `id_hallazgo` (vacío = el primero). Muestra sus nodos con score y motivos, y las aristas que lo forman.

# COMMAND ----------

hid = dbutils.widgets.get("id_hallazgo") or P.orderBy("patron", F.desc("monto")).first()["id_hallazgo"]
h = P.where(F.col("id_hallazgo") == hid).first()
print(f"{h['patron']} · {h['titulo']}\n{h['descripcion']}\nNodo principal: {h['nodo_principal']} · "
      f"{h['fecha_desde']} → {h['fecha_hasta']}\nDetalle: {h['detalle']}")
display(spark.table(D.t("grafo_nodos")).where(F.col("node_id").isin(list(h["nodos"])))
        .select("node_id", "node_type", "label", "score_riesgo", "motivos_riesgo", "trf_in_monto", "trf_out_monto"))
ini = F.date_sub(F.lit(FECHA_REF).cast("date"), VENTANA - 1)
display(spark.table(D.t("grafo_aristas"))
        .where(F.col("src_id").isin(list(h["nodos"])) & F.col("dst_id").isin(list(h["nodos"])))
        .where("grano <> 'MES'").where((F.col("grano") == "ESTATICO") | (F.col("periodo") >= ini))
        .groupBy("src_id", "dst_id", "edge_type", "subtipo")
        .agg(F.sum("n_ops").alias("n_ops"), F.sum("monto_total").alias("monto"), F.min("fecha_desde").alias("desde"),
             F.max("fecha_hasta").alias("hasta")).orderBy("edge_type"))

# COMMAND ----------

# MAGIC %md ## 3. Catálogo de patrones
# MAGIC Cada patrón = motivo + filtros por arista (se aplican antes de unir, por eficiencia) + filtro global. Para agregar
# MAGIC uno nuevo basta con agregar un diccionario a `PATRONES`.

# COMMAND ----------

display(spark.createDataFrame(
    [(p["codigo"], p["tipo"], p["titulo"], p["motivo"], p["grano"],
      "; ".join(f"{k}: {v}" for k, v in p["aristas"].items()), p.get("filtro", ""), p["descripcion"]) for p in PATRONES],
    "codigo string, tipo string, titulo string, motivo string, grano string, filtros_aristas string, filtro string, "
    "descripcion string"))

# COMMAND ----------

# MAGIC %md ## 4. Laboratorio: probar un motivo
# MAGIC Usa los widgets `lab_*`. Ejemplos:
# MAGIC * Ida y vuelta de montos altos: `(a)-[e1]->(b); (b)-[e2]->(a)` con `a.id < b.id`
# MAGIC * Abanico de salida: `(x)-[e1]->(m); (m)-[e2]->(y); (m)-[e3]->(z)` con `y.id < z.id AND x.id <> y.id AND x.id <> z.id`
# MAGIC * (valor por defecto) Dos personas que comparten dispositivo y una le transfiere a la otra:
# MAGIC   `(a)-[e1]->(d); (b)-[e2]->(d); (a)-[e3]->(b)`
# MAGIC
# MAGIC En los filtros por arista se escriben los campos sin prefijo (`edge_type`, `subtipo`, `monto_total`, `n_ops`,
# MAGIC `fecha_desde`, `fecha_hasta`); en el filtro global se usan los nombres del motivo (`a.node_type`, `e1.monto_total`).

# COMMAND ----------

V, E_par, E_dia = grafo_motivos(spark, D, FECHA_REF, VENTANA)
filtros = {}
for parte in dbutils.widgets.get("lab_aristas").split(";"):
    if ":" in parte:
        k, v = parte.split(":", 1)
        filtros[k.strip()] = v.strip()
E = E_dia if dbutils.widgets.get("lab_grano") == "DIA" else E_par
res = encontrar(V, E, dbutils.widgets.get("lab_motivo"), filtros, dbutils.widgets.get("lab_filtro") or None, MOTOR)
print("Apariciones:", res.count())
display(res.limit(100))

# COMMAND ----------

# MAGIC %md ## 5. Volver a ejecutar la detección
# MAGIC Reescribe `grafo_patrones` y `grafo_patrones_nodos` con el motor elegido. Con `graphframes` (cluster ML) sirve para
# MAGIC comprobar que ambos motores entregan los mismos hallazgos: compara los conteos con la sección 1.

# COMMAND ----------

antes = {r["patron"]: r["count"] for r in P.groupBy("patron").count().collect()}
despues = detectar_patrones(spark, D, FECHA_REF, VENTANA, MOTOR)
display(spark.createDataFrame([(k, antes.get(k, 0), despues.get(k, 0)) for k in sorted(set(antes) | set(despues))],
                              "patron string, antes long, ahora long"))
