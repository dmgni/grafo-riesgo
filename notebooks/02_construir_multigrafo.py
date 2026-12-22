# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Construcción del multigrafo y features de nodos
# MAGIC
# MAGIC | Tabla | Contenido | Clustering |
# MAGIC |---|---|---|
# MAGIC | `grafo_detalle_eventos` | Un registro por transferencia, compra o login (drill-down de la app) | `src_id, dst_id` |
# MAGIC | `grafo_aristas` | Multigrafo agregado por `(src, dst, tipo, subtipo, periodo)` en grano **DIA** y **MES**; relaciones estructurales en grano **ESTATICO** | `src_id, dst_id` |
# MAGIC | `grafo_nodos` | Personas, empresas, dispositivos y comercios con atributos, features, métricas de red y score | `node_id` |
# MAGIC | `grafo_adyacencia` | Índice de la app: aristas en ambos sentidos, máx. `max_vecinos_indice` vecinos por nodo, sin nodos excluidos | `node_id` |
# MAGIC | `grafo_exclusiones` | Nodos que no se exploran (cuentas propias del banco, recaudadores...). La mantiene el área | — |
# MAGIC | `grafo_patrones` | Hallazgos de la búsqueda de patrones (anillos, mulas, retorno vía filial, empresa de familiar) | — |
# MAGIC | `grafo_patrones_nodos` | Hallazgos por nodo, para la app | `node_id` |
# MAGIC | `grafo_auditoria` | Quién consultó qué en la app | — |
# MAGIC | `grafo_meta`, `grafo_casos_demo` | Metadatos para la app | — |
# MAGIC
# MAGIC **Modo `incremental`**: reprocesa desde el inicio del mes de (última fecha cargada − `dias_reproceso`) y reemplaza
# MAGIC solo esas filas con Delta `replaceWhere`; es idempotente. Usar `completo` la primera vez o tras cambiar la lógica.
# MAGIC
# MAGIC **Motor de métricas**: `spark` (por defecto) calcula PageRank ponderado por monto y comunidades (Label Propagation
# MAGIC ponderado) con DataFrames: corre en serverless y escala. `networkx` sirve para comparar en volúmenes de PoC y
# MAGIC `graphframes` (sin pesos) requiere cluster clásico con Databricks Runtime ML.
# MAGIC
# MAGIC **Motor de patrones**: busca los motivos del catálogo `PATRONES` (`src/grafo_riesgo/patrones.py`) y escribe
# MAGIC `grafo_patrones` y `grafo_patrones_nodos`. `spark` corre en serverless; `graphframes` usa `GraphFrame.find`.
# MAGIC
# MAGIC **Para el banco** solo cambia la celda de *Fuentes*: se reemplaza `FuentesSinteticas` por una subclase que lea las
# MAGIC tablas reales (plantilla en `src/grafo_riesgo/fuentes_banco_plantilla.py`). El resto del notebook y la app no cambian.

# COMMAND ----------

# MAGIC %pip install networkx==3.4.2 --quiet

# COMMAND ----------

dbutils.widgets.text("catalogo", "workspace", "Catálogo")
dbutils.widgets.text("esquema", "grafo_pla", "Esquema")
dbutils.widgets.dropdown("modo", "completo", ["completo", "incremental"], "Modo de carga")
dbutils.widgets.text("dias_reproceso", "3", "Días a reprocesar (incremental)")
dbutils.widgets.dropdown("motor_metricas", "spark", ["spark", "networkx", "graphframes", "ninguno"], "Motor PageRank/comunidades")
dbutils.widgets.dropdown("motor_patrones", "spark", ["spark", "graphframes", "ninguno"], "Motor búsqueda de patrones")
dbutils.widgets.text("max_vecinos_indice", "500", "Máx. vecinos por nodo en el índice de la app")
dbutils.widgets.text("ventana_dias", "90", "Ventana features (días)")
dbutils.widgets.text("umbral_fraccionamiento", "5000000", "Umbral pitufeo (CLP)")
dbutils.widgets.text("hub_grado", "150", "Grado para marcar hub")
dbutils.widgets.text("fecha_ref", "", "Fecha referencia features (vacío = última fecha)")

CATALOGO = dbutils.widgets.get("catalogo")
ESQUEMA = dbutils.widgets.get("esquema")

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from grafo_riesgo.construccion import Destino, FuentesSinteticas, pipeline_completo

D = Destino(catalogo=CATALOGO, esquema=ESQUEMA)
D.preparar(spark)

# COMMAND ----------

# MAGIC %md ### Fuentes (único punto que cambia en el banco)

# COMMAND ----------

fuentes = FuentesSinteticas(spark, D)
# En el banco:
# from grafo_riesgo.fuentes_banco_plantilla import FuentesBanco
# fuentes = FuentesBanco(spark, cat_fuente="<catalogo_productivo>", meses=13)

# COMMAND ----------

info = pipeline_completo(
    spark, D, fuentes=fuentes,
    modo=dbutils.widgets.get("modo"),
    dias_reproceso=int(dbutils.widgets.get("dias_reproceso")),
    motor_metricas=dbutils.widgets.get("motor_metricas"),
    motor_patrones=dbutils.widgets.get("motor_patrones"),
    max_vecinos_indice=int(dbutils.widgets.get("max_vecinos_indice")),
    ventana_dias=int(dbutils.widgets.get("ventana_dias")),
    umbral_fraccionamiento=float(dbutils.widgets.get("umbral_fraccionamiento")),
    hub_grado=int(dbutils.widgets.get("hub_grado")),
    fecha_ref=dbutils.widgets.get("fecha_ref") or None,
)
info

# COMMAND ----------

# MAGIC %md ### Validación rápida

# COMMAND ----------

for t in ("grafo_nodos", "grafo_aristas", "grafo_adyacencia", "grafo_detalle_eventos"):
    print(f"{t:25s} {spark.table(D.t(t)).count():>12,d}")

display(spark.sql(f"""
  SELECT node_type, count(*) AS nodos, round(avg(score_riesgo), 1) AS score_prom,
         sum(CASE WHEN score_riesgo >= 60 THEN 1 ELSE 0 END) AS score_alto, sum(CAST(es_hub AS INT)) AS hubs
  FROM {D.t('grafo_nodos')} GROUP BY node_type ORDER BY nodos DESC"""))

# COMMAND ----------

display(spark.sql(f"""
  SELECT node_id, node_type, label, score_riesgo, motivos_riesgo, comunidad, tam_comunidad
  FROM {D.t('grafo_nodos')} WHERE node_type IN ('PERSONA', 'EMPRESA')
  ORDER BY score_riesgo DESC LIMIT 50"""))

# COMMAND ----------

# MAGIC %md ### Prueba de la consulta que hace la app (1 salto)

# COMMAND ----------

semilla = spark.table(D.t("grafo_casos_demo")).first()["semillas"].split(",")[0]
display(spark.sql(f"""
  SELECT node_id, nbr_id, edge_type, subtipo, nbr_type, sum(n_ops) n_ops, sum(monto_total) monto
  FROM {D.t('grafo_adyacencia')} WHERE node_id = '{semilla}'
  GROUP BY ALL ORDER BY monto DESC NULLS LAST"""))
