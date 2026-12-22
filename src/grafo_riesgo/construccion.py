"""
Construccion del multigrafo de riesgo sobre Spark (Databricks o local).

Modelo de datos resultante (todas las tablas en <catalogo>.<esquema>):

grafo_detalle_eventos  Un registro por evento (transferencia, compra, login). Lo usa la app para
                       el "drill-down" de una arista. Clustering por (src_id, dst_id).
grafo_aristas          Multigrafo agregado por (src, dst, tipo, subtipo, periodo) en dos granos
                       (DIA y MES) para relaciones transaccionales; las estructurales (societarias,
                       familiares) tienen grano ESTATICO y vigencia fecha_desde / fecha_hasta.
grafo_nodos            Un nodo por entidad (persona, empresa, dispositivo, comercio) con atributos,
                       features de comportamiento, metricas de red y un score heuristico explicable.
grafo_adyacencia       Indice de consulta de la app: aristas en ambos sentidos, con tope de vecinos
                       por nodo y sin nodos excluidos. Clustering por node_id.
grafo_exclusiones      Nodos que no se exploran (cuentas propias, recaudadores...). La mantiene el area.
grafo_auditoria        Quien consulto que en la app.
grafo_meta / grafo_casos_demo  Metadatos para la app.

Para llevarlo al banco solo se implementa una subclase de `Fuentes` (mapeo de tablas fuente);
el resto del pipeline y la app no cambian mientras se respete este contrato.
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

TIPOS_ARISTA = {
    # tipo: (dirigida, transaccional, color, descripcion)
    "TRANSFERENCIA": (True, True, "#2563eb", "Transferencias electronicas"),
    "COMPRA_TC": (True, True, "#ea580c", "Compras con tarjeta de credito"),
    "COMPRA_TD": (True, True, "#ca8a04", "Compras con tarjeta de debito"),
    "SOCIETARIA": (True, False, "#7c3aed", "Socio / representante legal"),
    "FAMILIAR": (False, False, "#db2777", "Relacion familiar"),
    "DISPOSITIVO": (True, True, "#059669", "Uso de dispositivo (login)"),
}


@dataclass
class Destino:
    """Donde se leen/escriben las tablas. catalogo=None para Spark local."""
    catalogo: str | None
    esquema: str
    en_databricks: bool = field(default_factory=lambda: "DATABRICKS_RUNTIME_VERSION" in os.environ)

    def t(self, nombre: str) -> str:
        return f"{self.catalogo}.{self.esquema}.{nombre}" if self.catalogo else f"{self.esquema}.{nombre}"

    def preparar(self, spark: SparkSession):
        if self.catalogo:
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.catalogo}.{self.esquema}")
        else:
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {self.esquema}")

    def escribir(self, spark: SparkSession, df: DataFrame, nombre: str, cluster_by: list[str] | None = None,
                 optimizar: bool = True):
        tabla = self.t(nombre)
        if self.en_databricks and cluster_by:
            vista = f"_tmp_{nombre}"
            df.createOrReplaceTempView(vista)
            spark.sql(f"CREATE OR REPLACE TABLE {tabla} CLUSTER BY ({', '.join(cluster_by)}) AS SELECT * FROM {vista}")
            if optimizar:
                spark.sql(f"OPTIMIZE {tabla}")
        else:
            df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabla)
        return tabla

    def existe(self, spark: SparkSession, nombre: str) -> bool:
        try:
            spark.table(self.t(nombre)).limit(0).collect()
            return True
        except Exception:  # noqa: BLE001
            return False

    def reemplazar(self, spark: SparkSession, df: DataFrame, nombre: str, condicion: str,
                   cluster_by: list[str] | None = None):
        """Reemplaza solo las filas que cumplen `condicion` (carga incremental idempotente).

        En Databricks usa Delta `replaceWhere` (atomico). En Spark local (parquet, sin Delta) lo emula
        reescribiendo la tabla: suficiente para probar la logica, no para volumen."""
        tabla = self.t(nombre)
        if not self.existe(spark, nombre):
            return self.escribir(spark, df, nombre, cluster_by)
        if self.en_databricks:
            df.write.format("delta").mode("overwrite").option("replaceWhere", condicion).saveAsTable(tabla)
            if cluster_by:
                spark.sql(f"OPTIMIZE {tabla}")
        else:
            viejo = spark.table(tabla).where(f"NOT ({condicion})")
            tmp = f"{nombre}__tmp"
            viejo.unionByName(df.select(*viejo.columns)).write.mode("overwrite").saveAsTable(self.t(tmp))
            spark.sql(f"DROP TABLE {tabla}")
            spark.table(self.t(tmp)).write.mode("overwrite").saveAsTable(tabla)
            spark.sql(f"DROP TABLE {self.t(tmp)}")
        return tabla


# ---------------------------------------------------------------------------
# 1. Fuentes -> contrato comun (UNICO punto a adaptar en el banco)
# ---------------------------------------------------------------------------

class Fuentes:
    """Contrato que el resto del pipeline consume. Para el banco se crea una subclase que
    implementa estos 5 metodos sobre las tablas reales (ver fuentes_banco_plantilla.py).

    eventos(desde) src_id, dst_id, edge_type, subtipo, fecha_hora, monto(double), canal, detalle(json string)
                  edge_type en TRANSFERENCIA | COMPRA_TC | COMPRA_TD | DISPOSITIVO (o nuevos tipos).
                  Para DISPOSITIVO, `detalle` debe traer ip, tipo_dispositivo, sistema_operativo.
                  `desde` (yyyy-mm-dd) permite leer solo lo nuevo en la carga incremental: aplicarlo
                  sobre la columna de particion/fecha de la fuente para que haya pruning.
    relaciones()  src_id, dst_id, edge_type, subtipo, fecha_desde(date), fecha_hasta(date), attrs(json string)
                  edge_type en SOCIETARIA | FAMILIAR (o nuevos tipos estructurales).
    clientes()    rut, tipo_persona(NATURAL|JURIDICA), nombre, es_cliente, fecha_nacimiento, fecha_alta,
                  segmento, comuna, region, actividad, renta_estimada, es_pep, en_lista_restrictiva
    comercios()   comercio_id, nombre, rubro, mcc, riesgo_rubro(bajo|medio|alto), comuna, region
    alertas()     rut, tipo(FRAUDE|PLA), estado
    """

    def eventos(self, desde: str | None = None) -> DataFrame: ...
    def relaciones(self) -> DataFrame: ...
    def clientes(self) -> DataFrame: ...
    def comercios(self) -> DataFrame: ...
    def alertas(self) -> DataFrame: ...


class FuentesSinteticas(Fuentes):
    """Implementacion sobre las tablas que crea el notebook 01 (datos sinteticos)."""

    def __init__(self, spark: SparkSession, D: Destino):
        self.spark, self.D = spark, D

    def _t(self, n):
        return self.spark.table(self.D.t(n))

    def eventos(self, desde=None):
        def f(df):
            return df.where(F.col("fecha_hora") >= F.lit(desde).cast("timestamp")) if desde else df
        trf = f(self._t("transferencias")).select(
            F.col("rut_origen").alias("src_id"), F.col("rut_destino").alias("dst_id"),
            F.lit("TRANSFERENCIA").alias("edge_type"), F.lit("").alias("subtipo"),
            "fecha_hora", F.col("monto").cast("double").alias("monto"), "canal",
            F.to_json(F.struct("trx_id", "banco_destino", "device_id")).alias("detalle"))
        com = f(self._t("compras_tarjeta")).select(
            F.col("rut").alias("src_id"), F.col("comercio_id").alias("dst_id"),
            F.concat(F.lit("COMPRA_"), F.col("tipo_tarjeta")).alias("edge_type"), F.lit("").alias("subtipo"),
            "fecha_hora", F.col("monto").cast("double").alias("monto"), F.lit("POS/ECOM").alias("canal"),
            F.to_json(F.struct("trx_id", "mcc", "pais")).alias("detalle"))
        ses = f(self._t("sesiones_dispositivo")).select(
            F.col("rut").alias("src_id"), F.col("device_id").alias("dst_id"),
            F.lit("DISPOSITIVO").alias("edge_type"), F.lit("").alias("subtipo"),
            "fecha_hora", F.lit(None).cast("double").alias("monto"), "canal",
            F.to_json(F.struct("sesion_id", "ip", "tipo_dispositivo", "sistema_operativo")).alias("detalle"))
        return trf.unionByName(com).unionByName(ses)

    def relaciones(self):
        soc = self._t("relaciones_societarias").select(
            F.col("rut_socio").alias("src_id"), F.col("rut_empresa").alias("dst_id"),
            F.lit("SOCIETARIA").alias("edge_type"), F.col("rol").alias("subtipo"),
            F.col("fecha_inicio").cast("date").alias("fecha_desde"),
            F.coalesce(F.col("fecha_fin").cast("date"), F.lit("9999-12-31").cast("date")).alias("fecha_hasta"),
            F.to_json(F.struct("rol", "pct_participacion")).alias("attrs"))
        fam = self._t("relaciones_familiares").select(
            # canonico: src < dst porque la relacion no es dirigida
            F.least("rut_1", "rut_2").alias("src_id"), F.greatest("rut_1", "rut_2").alias("dst_id"),
            F.lit("FAMILIAR").alias("edge_type"), F.col("parentesco").alias("subtipo"),
            F.lit("1900-01-01").cast("date").alias("fecha_desde"), F.lit("9999-12-31").cast("date").alias("fecha_hasta"),
            F.to_json(F.struct("parentesco", "fuente")).alias("attrs"))
        return soc.unionByName(fam)

    def clientes(self):
        return self._t("clientes")

    def comercios(self):
        return self._t("comercios")

    def alertas(self):
        return self._t("alertas")


# ---------------------------------------------------------------------------
# 2. Aristas
# ---------------------------------------------------------------------------

def construir_aristas(spark: SparkSession, D: Destino, fuentes: Fuentes, modo: str = "completo",
                      dias_reproceso: int = 3) -> dict:
    """Construye grafo_detalle_eventos y grafo_aristas.

    grafo_aristas guarda cada relacion transaccional en DOS granos:
      grano='DIA'  una fila por (src, dst, tipo, dia)  -> filtros de periodo exactos en los bordes
      grano='MES'  una fila por (src, dst, tipo, mes)  -> los meses completos se leen agregados
    y las relaciones estructurales con grano='ESTATICO' y vigencia fecha_desde/fecha_hasta.
    La app combina meses completos + dias de los meses parciales: el resultado es exacto y lee
    hasta ~30 veces menos filas que con solo grano diario.

    modo='incremental' reprocesa desde el inicio del mes de (ultima fecha cargada - dias_reproceso)
    y reemplaza solo esas filas (idempotente: se puede relanzar sin duplicar).
    """
    assert modo in ("completo", "incremental")
    corte = None
    if modo == "incremental" and D.existe(spark, "grafo_detalle_eventos"):
        ult = spark.table(D.t("grafo_detalle_eventos")).agg(F.max("fecha")).first()[0]
        if ult is not None:
            corte = spark.sql(f"SELECT CAST(trunc(date_sub(DATE '{ult}', {int(dias_reproceso)}), 'MM') AS STRING)").first()[0]

    eventos = (fuentes.eventos(corte)
               .where("src_id IS NOT NULL AND dst_id IS NOT NULL")
               .withColumn("fecha", F.to_date("fecha_hora")))
    if corte:
        eventos = eventos.where(F.col("fecha") >= F.lit(corte).cast("date"))
    detalle = eventos.select("src_id", "dst_id", "edge_type", "fecha", "fecha_hora", "monto", "canal", "detalle")

    dirigidas = F.create_map(*[x for k, v in TIPOS_ARISTA.items() for x in (F.lit(k), F.lit(v[0]))])

    def agregar(grano, periodo):
        return (eventos.withColumn("periodo", periodo)
                .groupBy("src_id", "dst_id", "edge_type", "subtipo", "periodo")
                .agg(F.count("*").alias("n_ops"), F.sum("monto").alias("monto_total"), F.max("monto").alias("monto_max"),
                     F.min("fecha").alias("fecha_desde"), F.max("fecha").alias("fecha_hasta"))
                .withColumn("grano", F.lit(grano)).withColumn("attrs", F.lit(None).cast("string")))

    din = agregar("DIA", F.col("fecha")).unionByName(agregar("MES", F.trunc("fecha", "MM")))
    est = (fuentes.relaciones().where("src_id IS NOT NULL AND dst_id IS NOT NULL")
           .groupBy("src_id", "dst_id", "edge_type", "subtipo")
           .agg(F.min("fecha_desde").alias("fecha_desde"), F.max("fecha_hasta").alias("fecha_hasta"),
                F.first("attrs").alias("attrs"))
           .select("src_id", "dst_id", "edge_type", "subtipo", F.lit(None).cast("date").alias("periodo"),
                   F.lit(1).cast("long").alias("n_ops"), F.lit(None).cast("double").alias("monto_total"),
                   F.lit(None).cast("double").alias("monto_max"), "fecha_desde", "fecha_hasta",
                   F.lit("ESTATICO").alias("grano"), "attrs"))
    aristas = (din.unionByName(est)
               .withColumn("dirigida", dirigidas[F.col("edge_type")])
               .withColumn("n_ops", F.col("n_ops").cast("long")))

    if corte:
        D.reemplazar(spark, detalle, "grafo_detalle_eventos", f"fecha >= DATE '{corte}'", ["src_id", "dst_id"])
        D.reemplazar(spark, aristas, "grafo_aristas",
                     f"grano = 'ESTATICO' OR periodo >= DATE '{corte}'", ["src_id", "dst_id"])
    else:
        D.escribir(spark, detalle, "grafo_detalle_eventos", cluster_by=["src_id", "dst_id"])
        D.escribir(spark, aristas, "grafo_aristas", cluster_by=["src_id", "dst_id"])

    rango = spark.table(D.t("grafo_detalle_eventos")).agg(F.min("fecha").alias("a"), F.max("fecha").alias("b")).first()
    return {"fecha_min": str(rango["a"]), "fecha_max": str(rango["b"]), "modo": modo,
            "corte_incremental": corte or ""}


# ---------------------------------------------------------------------------
# 3. Nodos + features
# ---------------------------------------------------------------------------

def construir_nodos(spark: SparkSession, D: Destino, fuentes: Fuentes, fecha_ref: str, ventana_dias: int = 90,
                    umbral_fraccionamiento: float = 5_000_000, hub_grado: int = 150,
                    motor_metricas: str = "spark", max_vecinos_indice: int = 500) -> DataFrame:
    A = spark.table(D.t("grafo_aristas")).where("grano <> 'MES'")  # DIA + ESTATICO: sin doble conteo
    E = spark.table(D.t("grafo_detalle_eventos"))
    cli = fuentes.clientes()
    comer = fuentes.comercios()
    alertas = fuentes.alertas()
    ref = F.lit(fecha_ref).cast("date")
    Ev = E.where(F.col("fecha") > F.date_sub(ref, ventana_dias))

    # --- universo de nodos -------------------------------------------------
    ids = A.select(F.col("src_id").alias("node_id")).union(A.select(F.col("dst_id").alias("node_id"))).distinct()
    base_cli = cli.select(
        F.col("rut").alias("node_id"),
        F.when(F.col("tipo_persona") == "JURIDICA", "EMPRESA").otherwise("PERSONA").alias("node_type"),
        F.col("nombre").alias("label"), "rut", "es_cliente", "segmento", "comuna", "region", "actividad",
        "renta_estimada", "es_pep", "en_lista_restrictiva",
        F.when(F.col("tipo_persona") == "NATURAL", F.floor(F.months_between(ref, "fecha_nacimiento") / 12))
         .alias("edad"),
        F.when(F.col("tipo_persona") == "JURIDICA", F.floor(F.months_between(ref, "fecha_nacimiento")))
         .alias("antiguedad_empresa_meses"),
        F.when(F.col("es_cliente"), F.floor(F.months_between(ref, "fecha_alta"))).alias("antiguedad_cliente_meses"))
    base_com = comer.select(
        F.col("comercio_id").alias("node_id"), F.lit("COMERCIO").alias("node_type"), F.col("nombre").alias("label"),
        F.col("rubro"), F.col("mcc"), F.col("riesgo_rubro"), F.col("comuna"), F.col("region"))

    nodos = (ids.join(base_cli, "node_id", "left").join(base_com, "node_id", "left")
             .select("node_id",
                     F.coalesce(base_cli.node_type, base_com.node_type,
                                F.when(F.col("node_id").startswith("DEV-"), "DISPOSITIVO"),
                                F.when(F.expr("try_cast(split(node_id, '-')[0] AS BIGINT)") >= 50_000_000, "EMPRESA"),
                                F.lit("PERSONA")).alias("node_type"),
                     F.coalesce(base_cli.label, base_com.label, F.col("node_id")).alias("label"),
                     "rut", F.coalesce("es_cliente", F.lit(False)).alias("es_cliente"), "segmento",
                     F.coalesce(base_cli.comuna, base_com.comuna).alias("comuna"),
                     F.coalesce(base_cli.region, base_com.region).alias("region"),
                     "actividad", "renta_estimada", F.coalesce("es_pep", F.lit(False)).alias("es_pep"),
                     F.coalesce("en_lista_restrictiva", F.lit(False)).alias("en_lista_restrictiva"),
                     "edad", "antiguedad_empresa_meses", "antiguedad_cliente_meses", "rubro", "mcc", "riesgo_rubro"))

    # --- features transaccionales (ventana) -------------------------------
    trf = Ev.where("edge_type = 'TRANSFERENCIA'")
    lo_umbral = umbral_fraccionamiento * 0.88
    f_out = trf.groupBy(F.col("src_id").alias("node_id")).agg(
        F.count("*").alias("trf_out_n"), F.sum("monto").alias("trf_out_monto"),
        F.countDistinct("dst_id").alias("trf_out_contrapartes"))
    f_in = trf.groupBy(F.col("dst_id").alias("node_id")).agg(
        F.count("*").alias("trf_in_n"), F.sum("monto").alias("trf_in_monto"),
        F.countDistinct("src_id").alias("trf_in_contrapartes"),
        F.sum(F.when((F.col("monto") >= lo_umbral) & (F.col("monto") < umbral_fraccionamiento), 1).otherwise(0))
         .alias("trf_in_bajo_umbral_n"),
        F.countDistinct(F.when((F.col("monto") >= lo_umbral) & (F.col("monto") < umbral_fraccionamiento),
                               F.col("src_id"))).alias("trf_in_bajo_umbral_origenes"))
    comp = Ev.where("edge_type LIKE 'COMPRA_%'").join(
        comer.select(F.col("comercio_id").alias("dst_id"), "riesgo_rubro"), "dst_id", "left")
    f_comp = comp.groupBy(F.col("src_id").alias("node_id")).agg(
        F.sum(F.when(F.col("edge_type") == "COMPRA_TC", 1).otherwise(0)).alias("compras_tc_n"),
        F.sum(F.when(F.col("edge_type") == "COMPRA_TC", F.col("monto")).otherwise(0)).alias("compras_tc_monto"),
        F.sum(F.when(F.col("edge_type") == "COMPRA_TD", 1).otherwise(0)).alias("compras_td_n"),
        F.sum(F.when(F.col("edge_type") == "COMPRA_TD", F.col("monto")).otherwise(0)).alias("compras_td_monto"),
        F.sum(F.when(F.col("riesgo_rubro") == "alto", F.col("monto")).otherwise(0)).alias("compras_alto_riesgo_monto"),
        F.sum(F.when((F.col("edge_type") == "COMPRA_TC") & (F.col("fecha") > F.date_sub(ref, 30)), F.col("monto"))
              .otherwise(0)).alias("compras_tc_monto_30d"))
    f_vtas = comp.groupBy(F.col("dst_id").alias("node_id")).agg(
        F.countDistinct("src_id").alias("comercio_clientes_ventana"), F.sum("monto").alias("comercio_ventas_ventana"))

    # --- dispositivos (todo el historico) ---------------------------------
    dev = A.where("edge_type = 'DISPOSITIVO'")
    f_dev_nodo = dev.groupBy(F.col("dst_id").alias("node_id")).agg(
        F.countDistinct("src_id").alias("dispositivo_n_ruts"), F.sum("n_ops").alias("dispositivo_n_sesiones"),
        F.min("fecha_desde").alias("dispositivo_primer_uso"), F.max("fecha_hasta").alias("dispositivo_ultimo_uso"))
    ses_info = E.where("edge_type = 'DISPOSITIVO'").groupBy(F.col("dst_id").alias("node_id")).agg(
        F.countDistinct(F.get_json_object("detalle", "$.ip")).alias("dispositivo_n_ips"),
        F.first(F.get_json_object("detalle", "$.tipo_dispositivo")).alias("dispositivo_tipo"),
        F.first(F.get_json_object("detalle", "$.sistema_operativo")).alias("dispositivo_so"))
    f_dev_rut = (dev.select("src_id", "dst_id").distinct()
                 .join(f_dev_nodo.select(F.col("node_id").alias("dst_id"), "dispositivo_n_ruts"), "dst_id")
                 .groupBy(F.col("src_id").alias("node_id"))
                 .agg(F.countDistinct("dst_id").alias("n_dispositivos"),
                      F.max("dispositivo_n_ruts").alias("max_ruts_por_dispositivo")))

    # --- relaciones estructurales -----------------------------------------
    soc = A.where("edge_type = 'SOCIETARIA'")
    f_soc_out = soc.groupBy(F.col("src_id").alias("node_id")).agg(F.countDistinct("dst_id").alias("n_empresas_vinculadas"))
    f_soc_in = soc.groupBy(F.col("dst_id").alias("node_id")).agg(F.countDistinct("src_id").alias("n_socios_y_rep"))
    fam = A.where("edge_type = 'FAMILIAR'")
    fam2 = fam.select(F.col("src_id").alias("node_id"), F.col("dst_id").alias("otro")).union(
        fam.select(F.col("dst_id").alias("node_id"), F.col("src_id").alias("otro")))
    peps = cli.where("es_pep").select(F.col("rut").alias("otro"))
    f_fam = fam2.groupBy("node_id").agg(F.countDistinct("otro").alias("n_familiares"))
    f_fam_pep = fam2.join(peps, "otro").groupBy("node_id").agg(F.lit(True).alias("familiar_de_pep"))

    f_al = alertas.groupBy(F.col("rut").alias("node_id")).agg(
        F.sum(F.when(F.col("tipo") == "FRAUDE", 1).otherwise(0)).alias("n_alertas_fraude"),
        F.sum(F.when(F.col("tipo") == "PLA", 1).otherwise(0)).alias("n_alertas_pla"),
        F.max(F.when(~F.col("estado").startswith("CERRADA"), True).otherwise(False)).alias("alerta_abierta"))

    vec = A.select(F.col("src_id").alias("node_id"), F.col("dst_id").alias("v")).union(
        A.select(F.col("dst_id").alias("node_id"), F.col("src_id").alias("v")))
    f_grado = vec.groupBy("node_id").agg(F.countDistinct("v").alias("grado_total"))

    for f in (f_out, f_in, f_comp, f_vtas, f_dev_nodo, ses_info, f_dev_rut, f_soc_out, f_soc_in, f_fam,
              f_fam_pep, f_al, f_grado):
        nodos = nodos.join(f, "node_id", "left")

    ceros = ["trf_out_n", "trf_out_monto", "trf_out_contrapartes", "trf_in_n", "trf_in_monto", "trf_in_contrapartes",
             "trf_in_bajo_umbral_n", "trf_in_bajo_umbral_origenes", "compras_tc_n", "compras_tc_monto", "compras_td_n",
             "compras_td_monto", "compras_alto_riesgo_monto", "compras_tc_monto_30d", "n_dispositivos", "max_ruts_por_dispositivo",
             "n_empresas_vinculadas", "n_socios_y_rep", "n_familiares", "n_alertas_fraude", "n_alertas_pla", "grado_total"]
    nodos = nodos.fillna(0, subset=ceros).fillna(False, subset=["familiar_de_pep", "alerta_abierta"])
    nodos = nodos.withColumn(
        "ratio_pasamanos",
        F.when((F.col("trf_in_monto") > 0) & (F.col("trf_out_monto") > 0),
               F.least("trf_in_monto", "trf_out_monto") / F.greatest("trf_in_monto", "trf_out_monto")).otherwise(0.0))
    nodos = (nodos.withColumn("es_hub", F.col("grado_total") > hub_grado)
             .withColumn("indice_truncado", F.col("grado_total") > max_vecinos_indice))

    # --- metricas de red ----------------------------------------------------
    if motor_metricas != "ninguno":
        met = metricas_red(spark, A, motor_metricas, D)
        if met is not None:
            nodos = nodos.join(met, "node_id", "left")
    for c, tipo in (("pagerank_trf", "double"), ("comunidad", "long"), ("tam_comunidad", "long")):
        if c not in nodos.columns:
            nodos = nodos.withColumn(c, F.lit(None).cast(tipo))

    nodos = agregar_score(nodos)
    nodos = nodos.withColumn("fecha_ref_features", ref).withColumn("ventana_dias", F.lit(ventana_dias))
    D.escribir(spark, nodos, "grafo_nodos", cluster_by=["node_id"])
    limpiar_temporales(spark, D)
    return spark.table(D.t("grafo_nodos"))


TEMPORALES = ["tmp_grafo_pr_aristas", "tmp_grafo_pr_vertices", "tmp_grafo_pr_0", "tmp_grafo_pr_1",
              "tmp_grafo_lp_aristas", "tmp_grafo_lp_0", "tmp_grafo_lp_1", "tmp_grafo_metricas"]


def limpiar_temporales(spark: SparkSession, D: Destino):
    for t in TEMPORALES:
        spark.sql(f"DROP TABLE IF EXISTS {D.t(t)}")


def agregar_score(nodos: DataFrame) -> DataFrame:
    """Score heuristico 0-100 y motivos legibles. Es explicable a proposito: en la PoC sirve
    para priorizar visualmente; en produccion se reemplaza o complementa con modelos."""
    ent = F.col("node_type").isin("PERSONA", "EMPRESA")
    reglas = [  # (condicion, puntos, motivo)
        (ent & F.col("en_lista_restrictiva"), 30, F.lit("En lista restrictiva")),
        (ent & F.col("es_pep"), 15, F.lit("PEP")),
        (ent & F.col("familiar_de_pep"), 10, F.lit("Familiar de PEP")),
        (ent & ((F.col("n_alertas_fraude") + F.col("n_alertas_pla")) > 0), 15,
         F.concat(F.lit("Alertas previas: "), (F.col("n_alertas_fraude") + F.col("n_alertas_pla")).cast("string"))),
        (ent & (F.col("ratio_pasamanos") >= 0.8) & (F.col("trf_in_monto") >= 2_000_000), 20,
         F.lit("Pasamanos: sale casi todo lo que entra")),
        (ent & (F.col("antiguedad_cliente_meses") < 6) & (F.col("trf_in_monto") >= 3_000_000), 15,
         F.lit("Cuenta nueva con alto flujo entrante")),
        (ent & (F.col("trf_in_bajo_umbral_origenes") >= 5), 25,
         F.concat(F.lit("Recibe fraccionado bajo umbral desde "), F.col("trf_in_bajo_umbral_origenes").cast("string"),
                  F.lit(" origenes"))),
        (ent & (F.col("max_ruts_por_dispositivo") >= 6), 25,
         F.concat(F.lit("Comparte dispositivo con "), (F.col("max_ruts_por_dispositivo") - 1).cast("string"),
                  F.lit(" RUT"))),
        (ent & F.col("max_ruts_por_dispositivo").between(4, 5), 10,  # tipico de hogares: pesa poco
         F.concat(F.lit("Comparte dispositivo con "), (F.col("max_ruts_por_dispositivo") - 1).cast("string"),
                  F.lit(" RUT"))),
        (ent & (F.col("compras_tc_monto_30d") >= 1_000_000) &
         (F.col("compras_tc_monto_30d") >= 3 * (F.col("compras_tc_monto") - F.col("compras_tc_monto_30d")) / 2), 20,
         F.lit("Alza abrupta de compras con TC en 30 dias")),
        (ent & (F.col("compras_alto_riesgo_monto") >= 1_000_000), 10, F.lit("Compras en rubros de alto riesgo")),
        ((F.col("node_type") == "EMPRESA") & (F.col("antiguedad_empresa_meses") < 30) &
         (F.col("trf_in_monto") >= 50_000_000), 15, F.lit("Empresa reciente con alto flujo")),
        ((F.col("node_type") == "PERSONA") & (F.col("n_empresas_vinculadas") >= 3) &
         (F.coalesce(F.col("renta_estimada"), F.lit(0)) < 700_000), 20,
         F.lit("Vinculado a 3+ empresas con renta baja (posible testaferro)")),
        ((F.col("node_type") == "DISPOSITIVO") & (F.col("dispositivo_n_ruts") >= 4),
         F.when(F.col("dispositivo_n_ruts") >= 6, F.least(F.lit(100), F.col("dispositivo_n_ruts") * 8 + 20))
          .otherwise(F.lit(25)),
         F.concat(F.lit("Usado por "), F.col("dispositivo_n_ruts").cast("string"), F.lit(" RUT"))),
        ((F.col("node_type") == "COMERCIO") & (F.col("riesgo_rubro") == "alto"), 40, F.lit("Rubro de alto riesgo")),
        ((F.col("node_type") == "COMERCIO") & (F.col("riesgo_rubro") == "medio"), 15, F.lit("Rubro de riesgo medio")),
    ]
    puntos = sum(F.when(c.isNotNull() & c, p).otherwise(0) for c, p, _ in reglas)
    motivos = F.concat_ws(" | ", *[F.when(c.isNotNull() & c, m) for c, _, m in reglas])
    return nodos.withColumn("score_riesgo", F.least(F.lit(100), puntos).cast("int")).withColumn("motivos_riesgo", motivos)


def metricas_red(spark: SparkSession, A: DataFrame, motor: str = "spark", D: Destino | None = None,
                 max_aristas_networkx: int = 3_000_000, iter_pagerank: int = 30, iter_comunidades: int = 8):
    """PageRank sobre transferencias y comunidades sobre el grafo sin compras (los comercios
    conectan a todos y arruinan las comunidades).

    Pesos (iguales en todos los motores ponderados):
      * PageRank: monto total historico de cada par ordenante -> beneficiario.
      * Comunidades: n de tipos de relacion distintos entre el par (transferencia + familiar = 2).

    motor:
      'spark' (por defecto, recomendado): PageRank ponderado y Label Propagation ponderado escritos
              con DataFrames. Corre en serverless y en clusters, y escala a cientos de millones de
              aristas (cada iteracion es un join + agregacion).
      'networkx': en el driver (PageRank ponderado + Louvain). Solo volumenes de PoC; sirve para
              comparar contra 'spark'.
      'graphframes': algoritmos de la libreria, SIN pesos (cada par cuenta igual). Requiere cluster
              clasico con Runtime ML. Se mantiene como alternativa.
      'auto' = 'spark'. 'ninguno' = no calcula.
    """
    base = (A.where("edge_type NOT LIKE 'COMPRA_%'")
            .groupBy("src_id", "dst_id", "edge_type")
            .agg(F.sum(F.coalesce("monto_total", F.lit(1.0))).alias("w")))
    if motor in ("spark", "auto"):
        return _metricas_spark(spark, base, D, iter_pagerank, iter_comunidades)
    if motor == "graphframes":
        return _metricas_graphframes(spark, base)
    n = base.count()
    if n > max_aristas_networkx:
        print(f"[metricas_red] {n:,} aristas: demasiado para networkx en el driver. Usa motor='spark'.")
        return None
    return _metricas_networkx(spark, base)


def _materializar(spark: SparkSession, D: Destino | None, df: DataFrame, nombre: str) -> DataFrame:
    """Corta el linaje entre iteraciones escribiendo una tabla temporal (funciona en serverless,
    donde no hay checkpoint de RDD)."""
    if D is None:
        return df.cache()
    D.escribir(spark, df, nombre, optimizar=False)
    return spark.table(D.t(nombre))


def _metricas_spark(spark: SparkSession, base: DataFrame, D: Destino | None, iter_pr: int, iter_lp: int,
                    amortiguacion: float = 0.85, peso_propio: float = 0.5) -> DataFrame:
    # ---------- PageRank ponderado por monto (iteracion de potencias) ----------
    trf = (base.where("edge_type = 'TRANSFERENCIA'").groupBy("src_id", "dst_id").agg(F.sum("w").alias("w"))
           .where("src_id <> dst_id"))
    salida = trf.groupBy("src_id").agg(F.sum("w").alias("w_salida"))
    E = _materializar(spark, D, trf.join(salida, "src_id")
                      .select("src_id", "dst_id", (F.col("w") / F.col("w_salida")).alias("p")), "tmp_grafo_pr_aristas")
    V = _materializar(spark, D, trf.select(F.col("src_id").alias("id")).union(trf.select(F.col("dst_id").alias("id")))
                      .distinct()
                      .join(salida.select(F.col("src_id").alias("id"), F.lit(False).alias("sin_salida")), "id", "left")
                      .select("id", F.col("sin_salida").isNull().alias("sin_salida")), "tmp_grafo_pr_vertices")
    n = V.count()
    if n:
        pr = V.select("id", "sin_salida", F.lit(1.0 / n).alias("pr"))
        for i in range(iter_pr):
            colgante = pr.where("sin_salida").agg(F.sum("pr")).first()[0] or 0.0  # masa de nodos sin salida
            aporte = (E.join(pr.select(F.col("id").alias("src_id"), "pr"), "src_id")
                      .groupBy(F.col("dst_id").alias("id")).agg(F.sum(F.col("pr") * F.col("p")).alias("a")))
            pr = (V.join(aporte, "id", "left")
                  .select("id", "sin_salida",
                          ((1 - amortiguacion) / n + amortiguacion * (F.coalesce("a", F.lit(0.0)) + colgante / n)).alias("pr")))
            pr = _materializar(spark, D, pr, f"tmp_grafo_pr_{i % 2}")
        pr = pr.select(F.col("id").alias("node_id"), (F.col("pr") * n).alias("pagerank_trf"))  # 1 = promedio
    else:
        pr = spark.createDataFrame([], "node_id string, pagerank_trf double")

    # ---------- Label Propagation ponderado (comunidades) ----------
    pares = (base.select(F.least("src_id", "dst_id").alias("a"), F.greatest("src_id", "dst_id").alias("b"), "edge_type")
             .where("a <> b").groupBy("a", "b").agg(F.countDistinct("edge_type").cast("double").alias("w")))
    U = _materializar(spark, D, pares.select(F.col("a").alias("u"), F.col("b").alias("v"), "w")
                      .union(pares.select(F.col("b").alias("u"), F.col("a").alias("v"), "w")), "tmp_grafo_lp_aristas")
    etiquetas = U.select(F.col("u").alias("id")).distinct().withColumn("label", F.col("id"))
    from pyspark.sql.window import Window
    w_mejor = Window.partitionBy("id").orderBy(F.desc("peso"), "label")
    for i in range(iter_lp):
        # cada nodo adopta la etiqueta con mayor peso entre sus vecinos (+ su propia etiqueta con peso 0,5
        # para estabilizar y evitar oscilaciones); empates -> la etiqueta menor
        votos = (U.join(etiquetas.select(F.col("id").alias("v"), "label"), "v")
                 .select(F.col("u").alias("id"), "label", "w")
                 .unionByName(etiquetas.select("id", "label", F.lit(peso_propio).alias("w")))
                 .groupBy("id", "label").agg(F.sum("w").alias("peso")))
        etiquetas = votos.withColumn("r", F.row_number().over(w_mejor)).where("r = 1").select("id", "label")
        etiquetas = _materializar(spark, D, etiquetas, f"tmp_grafo_lp_{i % 2}")
    tam = etiquetas.groupBy("label").agg(F.count("*").alias("tam_comunidad"))
    num = tam.withColumn("comunidad", F.row_number().over(Window.orderBy(F.desc("tam_comunidad"), "label")) - 1)
    com = etiquetas.join(num, "label").select(F.col("id").alias("node_id"), F.col("comunidad").cast("long"),
                                              F.col("tam_comunidad").cast("long"))
    out = com.join(pr, "node_id", "outer").select("node_id", "pagerank_trf", "comunidad", "tam_comunidad")
    return _materializar(spark, D, out, "tmp_grafo_metricas")


def _metricas_graphframes(spark: SparkSession, base: DataFrame) -> DataFrame:
    """Alternativa con la libreria GraphFrames. Ojo: sus PageRank y Label Propagation no usan pesos."""
    from graphframes import GraphFrame  # noqa: F401  (Databricks Runtime ML la incluye)

    e_all = base.select(F.col("src_id").alias("src"), F.col("dst_id").alias("dst"), "edge_type")
    v = e_all.select(F.col("src").alias("id")).union(e_all.select(F.col("dst").alias("id"))).distinct()
    trf = e_all.where("edge_type = 'TRANSFERENCIA'").select("src", "dst").distinct()
    pr = (GraphFrame(v, trf).pageRank(resetProbability=0.15, maxIter=10).vertices
          .select(F.col("id").alias("node_id"), F.col("pagerank").alias("pagerank_trf")))
    # comunidades: label propagation sobre el grafo no dirigido (escala lineal, apto para cientos de millones)
    und = e_all.select("src", "dst").union(e_all.select(F.col("dst").alias("src"), F.col("src").alias("dst"))).distinct()
    lp = GraphFrame(v, und).labelPropagation(maxIter=5).select(F.col("id").alias("node_id"), F.col("label").alias("comunidad"))
    tam = lp.groupBy("comunidad").agg(F.count("*").alias("tam_comunidad"))
    return (lp.join(tam, "comunidad").join(pr, "node_id", "outer")
            .select("node_id", "pagerank_trf", F.col("comunidad").cast("long"), F.col("tam_comunidad").cast("long")))


def _metricas_networkx(spark: SparkSession, base: DataFrame) -> DataFrame | None:
    try:
        import networkx as nx
        import pandas as pd
    except ImportError:
        print("[metricas_red] networkx no disponible: se omiten PageRank y comunidades")
        return None
    pdf = base.toPandas()
    t = pdf[pdf.edge_type == "TRANSFERENCIA"].groupby(["src_id", "dst_id"], as_index=False)["w"].sum()
    G = nx.DiGraph()
    G.add_weighted_edges_from(t.itertuples(index=False, name=None))
    pr = nx.pagerank(G, alpha=0.85, weight="weight") if G.number_of_nodes() else {}
    U = nx.Graph()
    for s_, d_ in pdf[["src_id", "dst_id"]].itertuples(index=False, name=None):
        if U.has_edge(s_, d_):
            U[s_][d_]["weight"] += 1
        else:
            U.add_edge(s_, d_, weight=1)
    comms = nx.community.louvain_communities(U, weight="weight", seed=7) if U.number_of_nodes() else []
    filas = [(nodo, i, len(c)) for i, c in enumerate(sorted(comms, key=len, reverse=True)) for nodo in c]
    dfc = pd.DataFrame(filas, columns=["node_id", "comunidad", "tam_comunidad"])
    dfp = pd.DataFrame(list(pr.items()), columns=["node_id", "pagerank_trf"])
    out = dfc.merge(dfp, on="node_id", how="outer")
    out["pagerank_trf"] = out["pagerank_trf"] * max(1, len(out))  # escala ~1 = promedio
    return spark.createDataFrame(out[["node_id", "pagerank_trf", "comunidad", "tam_comunidad"]].astype(
        {"comunidad": "Int64", "tam_comunidad": "Int64"}))


# ---------------------------------------------------------------------------
# 4. Adyacencia (tabla de consulta de la app)
# ---------------------------------------------------------------------------

def construir_adyacencia(spark: SparkSession, D: Destino, max_vecinos_indice: int = 500):
    """Indice de consulta de la app.

    * Cada arista aparece en ambos sentidos (node_id -> nbr_id), con el tipo y grado del vecino.
    * Cada nodo conserva como maximo `max_vecinos_indice` vecinos: primero los estructurales
      (sociedades, familia), luego por monto y n de operaciones historicos. Asi un comercio con un
      millon de clientes o una empresa con 20 mil trabajadores nunca obliga a leer millones de
      filas en una consulta interactiva. El detalle completo sigue en grafo_aristas.
    * Se excluyen los nodos de grafo_exclusiones (cuentas propias del banco, recaudadores,
      procesadores de nomina...), que conectan a todos sin aportar a la investigacion.
    * Clustering por node_id: cada salto de la app lee pocos archivos.
    """
    A = spark.table(D.t("grafo_aristas"))
    excl = spark.table(D.t("grafo_exclusiones")).select("node_id")
    A = (A.join(excl.withColumnRenamed("node_id", "src_id"), "src_id", "left_anti")
          .join(excl.withColumnRenamed("node_id", "dst_id"), "dst_id", "left_anti"))
    cols = ["src_id", "dst_id", "edge_type", "subtipo", "dirigida", "grano", "periodo", "fecha_desde", "fecha_hasta",
            "n_ops", "monto_total", "monto_max", "attrs"]
    ambos = (A.select(F.col("src_id").alias("node_id"), F.col("dst_id").alias("nbr_id"), F.lit("OUT").alias("direccion"), *cols)
             .unionByName(A.select(F.col("dst_id").alias("node_id"), F.col("src_id").alias("nbr_id"),
                                   F.lit("IN").alias("direccion"), *cols)))

    # top-K vecinos por nodo (historico, sin doble conteo: MES + ESTATICO)
    from pyspark.sql.window import Window
    rel = (ambos.where("grano <> 'DIA'").groupBy("node_id", "nbr_id")
           .agg(F.max(F.when(F.col("grano") == "ESTATICO", 1).otherwise(0)).alias("estructural"),
                F.sum(F.coalesce("monto_total", F.lit(0.0))).alias("m"), F.sum("n_ops").alias("n")))
    w = Window.partitionBy("node_id").orderBy(F.desc("estructural"), F.desc("m"), F.desc("n"), "nbr_id")
    top = rel.withColumn("rk", F.row_number().over(w)).where(F.col("rk") <= max_vecinos_indice).select("node_id", "nbr_id")

    N = spark.table(D.t("grafo_nodos")).select(F.col("node_id").alias("nbr_id"), F.col("node_type").alias("nbr_type"),
                                               F.col("grado_total").alias("nbr_grado"))
    ady = ambos.join(top, ["node_id", "nbr_id"], "left_semi").join(N, "nbr_id", "left")
    D.escribir(spark, ady, "grafo_adyacencia", cluster_by=["node_id"])


def preparar_tablas_auxiliares(spark: SparkSession, D: Destino):
    """Crea (si no existen) la tabla de exclusiones y la de auditoria de la app."""
    if not D.existe(spark, "grafo_exclusiones"):
        D.escribir(spark, spark.createDataFrame([], "node_id string, motivo string, fecha_alta date"), "grafo_exclusiones")
    if not D.existe(spark, "grafo_patrones"):
        D.escribir(spark, spark.createDataFrame(
            [], "id_hallazgo string, patron string, titulo string, tipo string, descripcion string, nodo_principal string, "
                "nodos array<string>, n_nodos int, monto double, fecha_desde date, fecha_hasta date, detalle string, "
                "fecha_deteccion date, ventana_dias int"), "grafo_patrones")
    if not D.existe(spark, "grafo_patrones_nodos"):
        D.escribir(spark, spark.createDataFrame(
            [], "node_id string, id_hallazgo string, patron string, titulo string, tipo string, rol string"),
            "grafo_patrones_nodos")
    if not D.existe(spark, "grafo_auditoria"):
        D.escribir(spark, spark.createDataFrame(
            [], "ts timestamp, usuario string, accion string, ids string, parametros string, "
                "n_nodos int, n_aristas int, ms int, ok boolean, error string"), "grafo_auditoria")


def escribir_meta(spark: SparkSession, D: Destino, info: dict):
    meta = dict(info)
    meta["tipos_arista"] = {k: {"dirigida": v[0], "transaccional": v[1], "color": v[2], "descripcion": v[3]}
                            for k, v in TIPOS_ARISTA.items()}
    df = spark.createDataFrame([(k, json.dumps(v) if not isinstance(v, str) else v) for k, v in meta.items()],
                               "clave string, valor string")
    D.escribir(spark, df, "grafo_meta")
    try:
        D.escribir(spark, spark.table(D.t("casos_demo")), "grafo_casos_demo")
    except Exception:  # en el banco puede no existir
        D.escribir(spark, spark.createDataFrame([], "caso string, titulo string, tipo string, descripcion string, "
                                                    "semillas string, involucrados string, tipos_sugeridos string, "
                                                    "saltos_sugeridos long, desde_sugerido string, hasta_sugerido string"),
                   "grafo_casos_demo")


def pipeline_completo(spark: SparkSession, D: Destino, fuentes: Fuentes | None = None, modo: str = "completo",
                      dias_reproceso: int = 3, ventana_dias: int = 90, umbral_fraccionamiento: float = 5_000_000,
                      hub_grado: int = 150, max_vecinos_indice: int = 500, motor_metricas: str = "spark",
                      motor_patrones: str = "spark", fecha_ref: str | None = None) -> dict:
    fuentes = fuentes or FuentesSinteticas(spark, D)
    preparar_tablas_auxiliares(spark, D)
    info = construir_aristas(spark, D, fuentes, modo, dias_reproceso)
    construir_nodos(spark, D, fuentes, fecha_ref or info["fecha_max"], ventana_dias, umbral_fraccionamiento, hub_grado,
                    motor_metricas, max_vecinos_indice)
    construir_adyacencia(spark, D, max_vecinos_indice)
    if motor_patrones != "ninguno":
        from .patrones import detectar_patrones
        info["patrones"] = detectar_patrones(spark, D, fecha_ref or info["fecha_max"], ventana_dias, motor_patrones)
    info.update(ventana_dias=str(ventana_dias), hub_grado=str(hub_grado), umbral_fraccionamiento=str(umbral_fraccionamiento),
                max_vecinos_indice=str(max_vecinos_indice))
    escribir_meta(spark, D, info)
    return info
