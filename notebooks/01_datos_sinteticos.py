# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Datos sintéticos para la PoC
# MAGIC
# MAGIC Crea en `<catalogo>.<esquema>` las tablas que imitan las fuentes del banco: `clientes`, `comercios`,
# MAGIC `transferencias`, `compras_tarjeta`, `relaciones_societarias`, `relaciones_familiares`,
# MAGIC `sesiones_dispositivo`, `alertas` y `casos_demo`.
# MAGIC
# MAGIC Además del comportamiento normal (sueldos, transferencias entre conocidos, compras, logins) se plantan cuatro
# MAGIC patrones para la demo: **red de mulas**, **dispositivo compartido / identidad sintética**,
# MAGIC **sociedades circulares ligadas a un PEP** y **pitufeo**. Todo es ficticio.
# MAGIC
# MAGIC > En el banco este notebook **no se usa**: las fuentes reales se conectan en `02` con una clase `Fuentes`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "workspace", "Catálogo")
dbutils.widgets.text("esquema", "grafo_pla", "Esquema")
dbutils.widgets.text("n_personas", "6000", "N° personas")
dbutils.widgets.text("n_empresas", "600", "N° empresas")
dbutils.widgets.text("semilla", "42", "Semilla aleatoria")

CATALOGO = dbutils.widgets.get("catalogo")
ESQUEMA = dbutils.widgets.get("esquema")

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))  # código del paquete grafo_riesgo (desplegado por el bundle)

from grafo_riesgo.construccion import Destino
from grafo_riesgo.sintetico import ConfigSintetico, a_spark, generar

D = Destino(catalogo=CATALOGO, esquema=ESQUEMA)
D.preparar(spark)

# COMMAND ----------

cfg = ConfigSintetico(
    n_personas=int(dbutils.widgets.get("n_personas")),
    n_empresas=int(dbutils.widgets.get("n_empresas")),
    semilla=int(dbutils.widgets.get("semilla")),
)
tablas = generar(cfg)
for nombre, pdf in tablas.items():
    a_spark(spark, pdf, nombre).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(D.t(nombre))
    print(f"{D.t(nombre):55s} {len(pdf):>10,d} filas")

# COMMAND ----------

# MAGIC %md ### Casos plantados

# COMMAND ----------

display(spark.table(D.t("casos_demo")).select("caso", "tipo", "titulo", "semillas", "descripcion"))
