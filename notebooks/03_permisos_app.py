# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Permisos para la Databricks App
# MAGIC
# MAGIC La app lee **solo** las tablas `grafo_*`. Elige uno de los dos modos (variable `GRAFO_AUTH` en `app/app.yaml`):
# MAGIC
# MAGIC * **`app`** (PoC): consulta con el *service principal* de la app. Hay que darle permisos a ese principal; su
# MAGIC   *application id* aparece en la página de la app (pestaña de autorización / permisos).
# MAGIC * **`usuario`** (recomendado en el banco): consulta con la identidad del analista (*on-behalf-of*). Unity Catalog
# MAGIC   aplica los permisos de cada persona y `system.query.history` deja trazabilidad individual. Se otorgan permisos al
# MAGIC   grupo de analistas y se habilita el scope `sql` en la autorización de usuario de la app. Aun así, este notebook
# MAGIC   se ejecuta para el service principal: la app escribe `grafo_auditoria` con su propia identidad.

# COMMAND ----------

dbutils.widgets.text("catalogo", "workspace", "Catálogo")
dbutils.widgets.text("esquema", "grafo_pla", "Esquema")
dbutils.widgets.text("principal", "", "Application ID del service principal de la app")

CAT, ESQ, PRINCIPAL = (dbutils.widgets.get(k) for k in ("catalogo", "esquema", "principal"))
assert PRINCIPAL, "Completa el widget 'principal'"

# COMMAND ----------

TABLAS = ["grafo_nodos", "grafo_adyacencia", "grafo_detalle_eventos", "grafo_meta", "grafo_casos_demo",
          "grafo_patrones", "grafo_patrones_nodos"]
sentencias = [f"GRANT USE CATALOG ON CATALOG `{CAT}` TO `{PRINCIPAL}`",
              f"GRANT USE SCHEMA ON SCHEMA `{CAT}`.`{ESQ}` TO `{PRINCIPAL}`"]
sentencias += [f"GRANT SELECT ON TABLE `{CAT}`.`{ESQ}`.`{t}` TO `{PRINCIPAL}`" for t in TABLAS]
# la app escribe su auditoria siempre con su propia identidad (service principal)
sentencias += [f"GRANT SELECT, MODIFY ON TABLE `{CAT}`.`{ESQ}`.`grafo_auditoria` TO `{PRINCIPAL}`"]
for s in sentencias:
    print(s)
    spark.sql(s)
