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

# Permiso a nivel de ESQUEMA: cubre todas las tablas grafo_* actuales y futuras, y no se pierde cuando el job
# vuelve a crear una tabla (un GRANT por tabla puede perderse si la tabla se reemplaza).
sentencias = [
    f"GRANT USE CATALOG ON CATALOG `{CAT}` TO `{PRINCIPAL}`",
    f"GRANT USE SCHEMA, SELECT ON SCHEMA `{CAT}`.`{ESQ}` TO `{PRINCIPAL}`",
    # la app escribe su auditoria siempre con su propia identidad (service principal)
    f"GRANT MODIFY ON TABLE `{CAT}`.`{ESQ}`.`grafo_auditoria` TO `{PRINCIPAL}`",
]
for s_ in sentencias:
    print(s_)
    spark.sql(s_)

# COMMAND ----------

# MAGIC %md ### Verificación: el principal debe aparecer con SELECT en el esquema

# COMMAND ----------

display(spark.sql(f"SHOW GRANTS ON SCHEMA `{CAT}`.`{ESQ}`"))
