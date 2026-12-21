# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Prueba de volumen y de tiempos de respuesta
# MAGIC
# MAGIC Responde la pregunta de factibilidad con números: **¿cuánto tarda la app en armar la red de un RUT a 1, 2 y 3
# MAGIC saltos sobre el SQL warehouse, con N analistas a la vez?**
# MAGIC
# MAGIC 1. *(Opcional)* Multiplica los datos sintéticos `factor` veces en otro esquema y construye su grafo.
# MAGIC 2. Ejecuta exactamente el mismo código de la app (`app/backend/grafo.py`) contra el warehouse, usando la
# MAGIC    Statement Execution API, para una muestra de RUT al azar + los nodos con más relaciones (peor caso).
# MAGIC 3. Guarda cada medición en `grafo_prueba_carga` y muestra p50 / p95 por número de saltos.
# MAGIC
# MAGIC En el banco se salta el paso 1 y se apunta al esquema con datos reales del ambiente de desarrollo.

# COMMAND ----------

dbutils.widgets.text("catalogo", "workspace", "Catálogo")
dbutils.widgets.text("esquema_base", "grafo_pla", "Esquema con datos sintéticos base")
dbutils.widgets.text("factor", "20", "Factor de escala (0 = no escalar, usar esquema_base)")
dbutils.widgets.text("warehouse_id", "", "ID del SQL warehouse (el mismo de la app)")
dbutils.widgets.text("n_aleatorios", "100", "RUT aleatorios por prueba")
dbutils.widgets.text("n_peores", "20", "Nodos con más relaciones (peor caso)")
dbutils.widgets.text("concurrencia", "4", "Consultas simultáneas (analistas)")
dbutils.widgets.text("saltos", "1,2,3", "Saltos a probar")

CAT = dbutils.widgets.get("catalogo")
BASE = dbutils.widgets.get("esquema_base")
FACTOR = int(dbutils.widgets.get("factor"))
WID = dbutils.widgets.get("warehouse_id")
assert WID, "Completa warehouse_id (Compute > SQL Warehouses > tu warehouse > Connection details)"
ESQ = f"{BASE}_x{FACTOR}" if FACTOR > 1 else BASE

# COMMAND ----------

import os
import sys

from pyspark.sql import functions as F

sys.path.append(os.path.abspath("../src"))
from grafo_riesgo.construccion import Destino, pipeline_completo
from grafo_riesgo.escala import escalar_sintetico

D = Destino(CAT, ESQ)

# COMMAND ----------

# MAGIC %md ### 1. Datos escalados (se omite si factor ≤ 1 o si ya existen)

# COMMAND ----------

if FACTOR > 1 and not D.existe(spark, "grafo_adyacencia"):
    escalar_sintetico(spark, Destino(CAT, BASE), D, FACTOR)
    info = pipeline_completo(spark, D, motor_metricas="ninguno")  # PageRank no se necesita para medir tiempos
    print(info)
for t in ("grafo_nodos", "grafo_aristas", "grafo_adyacencia", "grafo_detalle_eventos"):
    print(f"{t:25s} {spark.table(D.t(t)).count():>15,d}")

# COMMAND ----------

# MAGIC %md ### 2. Misma lógica de la app contra el warehouse

# COMMAND ----------

os.environ.update(GRAFO_BACKEND="databricks", GRAFO_CATALOGO=CAT, GRAFO_ESQUEMA=ESQ, GRAFO_AUTH="app",
                  DATABRICKS_WAREHOUSE_ID=WID)
sys.path.append(os.path.abspath("../app"))
from backend import datos, grafo  # noqa: E402

datos._repo = datos.StatementRepo(WID)
meta = grafo.meta()
HASTA = meta["fecha_max"]
import datetime as dt  # noqa: E402

DESDE_90 = str(dt.date.fromisoformat(HASTA) - dt.timedelta(days=89))
print("Periodo de datos:", meta["fecha_min"], "→", HASTA)

# COMMAND ----------

n_al, n_peor = int(dbutils.widgets.get("n_aleatorios")), int(dbutils.widgets.get("n_peores"))
N = spark.table(D.t("grafo_nodos")).where("node_type IN ('PERSONA', 'EMPRESA')")
aleatorios = [r.node_id for r in N.where("grado_total > 0").orderBy(F.rand(7)).limit(n_al).collect()]
peores = [r.node_id for r in N.orderBy(F.desc("grado_total")).limit(n_peor).collect()]
muestras = [("aleatorio", x) for x in aleatorios] + [("peor_caso", x) for x in peores]
print(len(muestras), "semillas")

# COMMAND ----------

import time  # noqa: E402
from concurrent.futures import ThreadPoolExecutor  # noqa: E402


def medir(args):
    tipo, semilla, saltos, desde = args
    t0 = time.time()
    try:
        r = grafo.explorar(semilla, saltos=saltos, desde=desde, hasta=HASTA)
        st = r["stats"]
        return (tipo, semilla, saltos, desde, int((time.time() - t0) * 1000), st["nodos"], st["aristas"],
                st["consultas_sql"], st["truncado"], None)
    except Exception as e:  # noqa: BLE001
        return (tipo, semilla, saltos, desde, int((time.time() - t0) * 1000), 0, 0, 0, False, str(e)[:300])


trabajos = [(t, s, k, d) for t, s in muestras for k in map(int, dbutils.widgets.get("saltos").split(","))
            for d in (DESDE_90, meta["fecha_min"])]
with ThreadPoolExecutor(int(dbutils.widgets.get("concurrencia"))) as ex:
    resultados = list(ex.map(medir, trabajos))

res = spark.createDataFrame(
    resultados, "tipo string, semilla string, saltos int, desde string, ms int, nodos int, aristas int, "
                "consultas int, truncado boolean, error string") \
    .withColumn("factor", F.lit(FACTOR)).withColumn("concurrencia", F.lit(int(dbutils.widgets.get("concurrencia")))) \
    .withColumn("ts", F.current_timestamp())
res.write.mode("append").saveAsTable(Destino(CAT, BASE).t("grafo_prueba_carga"))

# COMMAND ----------

# MAGIC %md ### 3. Resultado

# COMMAND ----------

display(res.groupBy("tipo", "saltos", F.expr(f"CASE WHEN desde = '{DESDE_90}' THEN '90 dias' ELSE 'todo' END AS periodo"))
        .agg(F.count("*").alias("n"), F.expr("percentile_approx(ms, 0.5)").alias("p50_ms"),
             F.expr("percentile_approx(ms, 0.95)").alias("p95_ms"), F.max("ms").alias("max_ms"),
             F.avg("nodos").cast("int").alias("nodos_prom"), F.avg("consultas").alias("consultas_prom"),
             F.sum(F.col("error").isNotNull().cast("int")).alias("errores"))
        .orderBy("tipo", "saltos", "periodo"))
