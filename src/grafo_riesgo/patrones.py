"""
Busqueda de patrones (motivos) en el multigrafo.

Un motivo describe una estructura con la misma sintaxis de GraphFrames:

    "(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)"      anillo de 3 nodos

`encontrar()` lo resuelve con uno de dos motores que devuelven el MISMO formato (una columna struct
por cada nodo y arista con nombre, como GraphFrames.find):

* motor='spark' (por defecto): cadena de joins sobre DataFrames. Corre en serverless y en clusters.
  Aplica primero los filtros de cada arista y despues une, lo que lo hace mucho mas eficiente.
* motor='graphframes': GraphFrame(V, E).find(motivo). Requiere cluster clasico con Runtime ML.

Los filtros se escriben en SQL sobre esas columnas (p.ej. "e1.monto_total >= 1e7 AND a.id < b.id"),
asi que el mismo patron funciona con ambos motores.

`detectar_patrones()` ejecuta el catalogo PATRONES y escribe:
    grafo_patrones        un hallazgo por fila (patron, nodos, monto, fechas, detalle)
    grafo_patrones_nodos  hallazgos explotados por nodo (clustering node_id) para la app

Limitaciones (igual que GraphFrames): patrones de tamano fijo (sin caminos de largo variable) y sin
negacion "!" en el motor spark.
"""
from __future__ import annotations

import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .construccion import Destino

_TERMINO = re.compile(r"\((\w+)\)\s*-\s*\[(\w+)\]\s*->\s*\((\w+)\)")
_TRF = "edge_type = 'TRANSFERENCIA'"

# ---------------------------------------------------------------------------
# Catalogo de patrones. Para agregar uno nuevo basta con agregar un diccionario.
# ---------------------------------------------------------------------------
PATRONES = [
    dict(
        codigo="ANILLO_TRANSFERENCIAS", tipo="PLA", titulo="Anillo de transferencias A→B→C→A",
        descripcion="Tres entidades se transfieren montos relevantes en circulo dentro de la ventana: el dinero "
                    "vuelve a su origen (posible estratificacion o simulacion de operaciones).",
        motivo="(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)", grano="PAR",
        aristas={k: f"{_TRF} AND monto_total >= 10000000" for k in ("e1", "e2", "e3")},
        filtro="a.id < b.id AND a.id < c.id",  # una sola rotacion por anillo
        principal="a", nodos=["a", "b", "c"], transaccionales=["e1", "e2", "e3"],
    ),
    dict(
        codigo="MULA_REENVIO", tipo="FRAUDE", titulo="Cuenta nueva que reenvía lo recibido",
        descripcion="Cliente con menos de 6 meses de antiguedad que recibe transferencias de 3 o mas origenes "
                    "distintos y en el mismo dia o el siguiente reenvia al menos el 80% de cada una.",
        motivo="(v)-[e1]->(m); (m)-[e2]->(c)", grano="DIA",
        aristas={"e1": f"{_TRF} AND monto_total >= 500000", "e2": _TRF},
        filtro="v.id <> c.id AND m.antiguedad_cliente_meses < 6 "
               "AND e2.fecha_desde BETWEEN e1.fecha_desde AND date_add(e1.fecha_desde, 1) "
               "AND e2.monto_total >= 0.8 * e1.monto_total",
        principal="m", agrupar=dict(origen="v", destino="c", min_origenes=3), transaccionales=["e1", "e2"],
    ),
    dict(
        codigo="RETORNO_SOCIO_FILIAL", tipo="PLA", titulo="Filial transfiere al dueño final",
        descripcion="Una persona es socia de una empresa que a su vez es socia de otra, y esa segunda empresa "
                    "le transfiere dinero directamente: los fondos vuelven al beneficiario final saltando la "
                    "cadena societaria.",
        motivo="(s)-[e1]->(a); (a)-[e2]->(b); (b)-[e3]->(s)", grano="PAR",
        aristas={"e1": "edge_type = 'SOCIETARIA' AND subtipo = 'SOCIO'",
                 "e2": "edge_type = 'SOCIETARIA' AND subtipo = 'SOCIO'",
                 "e3": f"{_TRF} AND monto_total >= 1000000"},
        filtro="s.id <> b.id AND s.node_type = 'PERSONA'",
        principal="s", nodos=["s", "a", "b"], transaccionales=["e3"],
    ),
    dict(
        codigo="TRF_EMPRESA_FAMILIAR", tipo="PLA", titulo="Transferencia relevante a empresa de un familiar",
        descripcion="Una persona transfiere montos altos a una empresa en la que un familiar suyo es socio o "
                    "representante legal.",
        motivo="(x)-[e1]->(emp); (h)-[e2]->(emp); (x)-[e3]->(h)", grano="PAR",
        aristas={"e1": f"{_TRF} AND monto_total >= 5000000", "e2": "edge_type = 'SOCIETARIA'",
                 "e3": "edge_type = 'FAMILIAR'"},
        filtro="x.id <> h.id AND emp.node_type = 'EMPRESA' AND x.node_type = 'PERSONA'",
        principal="x", nodos=["x", "emp", "h"], transaccionales=["e1"],
    ),
]


# ---------------------------------------------------------------------------
# Motor de motivos
# ---------------------------------------------------------------------------

def parsear(motivo: str) -> list[tuple[str, str, str]]:
    terminos = _TERMINO.findall(motivo)
    if not terminos or len(terminos) != len([t for t in motivo.split(";") if t.strip()]):
        raise ValueError(f"Motivo no soportado: {motivo!r}. Use terminos '(a)-[e]->(b)' separados por ';'")
    return terminos


def encontrar(V: DataFrame, E: DataFrame, motivo: str, filtros_aristas: dict | None = None, filtro: str | None = None,
              motor: str = "spark") -> DataFrame:
    """V: vertices con columna `id`; E: aristas con `src`, `dst` y atributos.
    Devuelve una fila por aparicion del motivo con columnas struct por cada nodo y arista."""
    terminos = parsear(motivo)
    filtros_aristas = filtros_aristas or {}
    if motor == "graphframes":
        from graphframes import GraphFrame
        cond = [f"({c})" for c in filtros_aristas.values()]
        E_sub = E.where(" OR ".join(cond)) if cond and len(cond) == len(terminos) else E
        res = GraphFrame(V, E_sub).find(motivo)
        for _, e, _ in terminos:  # GraphFrames no filtra por arista: se aplica despues
            if e in filtros_aristas:
                res = res.where(_prefijar(filtros_aristas[e], e))
        return res.where(filtro) if filtro else res

    cols_e = E.columns
    df, vistos = None, []
    for s, e, d in terminos:
        Ei = E.where(filtros_aristas[e]) if e in filtros_aristas else E
        Ei = Ei.select(F.struct(*cols_e).alias(e), F.col("src").alias(f"__{s}"), F.col("dst").alias(f"__{d}"))
        if s == d:
            Ei = Ei.where(F.col(f"{e}.src") == F.col(f"{e}.dst"))
        if df is None:
            df = Ei
        else:
            comunes = [f"__{v}" for v in (s, d) if v in vistos]
            df = df.join(Ei, comunes) if comunes else df.crossJoin(Ei)
        vistos += [v for v in (s, d) if v not in vistos]
    cols_v = V.columns
    for v in vistos:
        df = df.join(V.select(F.struct(*cols_v).alias(v), F.col("id").alias(f"__{v}")), f"__{v}")
    orden = []
    for s, e, d in terminos:
        orden += [x for x in (s, e, d) if x not in orden]
    df = df.select(*orden)
    return df.where(filtro) if filtro else df


def _prefijar(cond: str, alias: str) -> str:
    """'edge_type = 'X' AND monto_total > 1' -> 'e1.edge_type = 'X' AND e1.monto_total > 1' (para GraphFrames)."""
    campos = ["edge_type", "subtipo", "monto_total", "monto_max", "n_ops", "fecha_desde", "fecha_hasta"]
    for c in campos:
        cond = re.sub(rf"(?<![\w.]){c}\b", f"{alias}.{c}", cond)
    return cond


# ---------------------------------------------------------------------------
# Grafo de trabajo para los motivos
# ---------------------------------------------------------------------------

def grafo_motivos(spark: SparkSession, D: Destino, fecha_ref: str, ventana_dias: int = 90, max_grado: int = 1000):
    """Vertices y aristas para buscar motivos dentro de la ventana:
    * E_par: una arista por (src, dst, tipo, subtipo) con lo transado en la ventana + relaciones vigentes.
    * E_dia: aristas transaccionales por dia (para patrones con secuencia temporal).
    Se excluyen nodos de grafo_exclusiones y nodos con grado > max_grado (hubs): ningun patron de interes
    para la investigacion pasa por un supermercado, y sin este filtro los joins explotan."""
    N = spark.table(D.t("grafo_nodos"))
    V = N.where(F.col("grado_total") <= max_grado).select(
        F.col("node_id").alias("id"), "node_type", "label", "antiguedad_cliente_meses", "antiguedad_empresa_meses",
        "renta_estimada", "es_pep", "score_riesgo", "grado_total")
    V = V.join(spark.table(D.t("grafo_exclusiones")).select(F.col("node_id").alias("id")), "id", "left_anti")
    ids = V.select("id")
    ini = F.date_sub(F.lit(fecha_ref).cast("date"), ventana_dias - 1)
    A = spark.table(D.t("grafo_aristas")).withColumnRenamed("src_id", "src").withColumnRenamed("dst_id", "dst")
    A = A.join(ids.withColumnRenamed("id", "src"), "src", "left_semi").join(ids.withColumnRenamed("id", "dst"), "dst", "left_semi")
    cols = ["src", "dst", "edge_type", "subtipo", "n_ops", "monto_total", "monto_max", "fecha_desde", "fecha_hasta"]
    dia = A.where((F.col("grano") == "DIA") & (F.col("periodo") >= ini)).select(*cols)
    est = A.where((F.col("grano") == "ESTATICO") & (F.col("fecha_hasta") >= ini)).select(*cols)
    fam = est.where("edge_type = 'FAMILIAR'")
    est = est.unionByName(fam.select(F.col("dst").alias("src"), F.col("src").alias("dst"), *cols[2:]))  # no dirigida
    par = (dia.groupBy("src", "dst", "edge_type", "subtipo")
           .agg(F.sum("n_ops").alias("n_ops"), F.sum("monto_total").alias("monto_total"), F.max("monto_max").alias("monto_max"),
                F.min("fecha_desde").alias("fecha_desde"), F.max("fecha_hasta").alias("fecha_hasta"))
           .unionByName(est))
    return V, par, dia.unionByName(est)


# ---------------------------------------------------------------------------
# Deteccion
# ---------------------------------------------------------------------------

def _hallazgos(res: DataFrame, p: dict) -> DataFrame:
    trx = p.get("transaccionales", [])
    def _ext(fn, campo):
        cols = [F.col(f"{e}.{campo}") for e in trx]
        return F.lit(None).cast("date") if not cols else cols[0] if len(cols) == 1 else fn(*cols)
    desde, hasta = _ext(F.least, "fecha_desde"), _ext(F.greatest, "fecha_hasta")
    monto = sum((F.coalesce(F.col(f"{e}.monto_total"), F.lit(0.0)) for e in trx), F.lit(0.0))
    if "agrupar" in p:
        g = p["agrupar"]
        out = (res.groupBy(F.col(f"{p['principal']}.id").alias("nodo_principal"))
               .agg(F.collect_set(F.col(f"{g['origen']}.id")).alias("origenes"),
                    F.collect_set(F.col(f"{g['destino']}.id")).alias("destinos"),
                    F.sum(F.col(f"{trx[0]}.monto_total")).alias("monto"),
                    F.min(desde).alias("fecha_desde"), F.max(hasta).alias("fecha_hasta"))
               .where(F.size("origenes") >= g["min_origenes"])
               .withColumn("nodos", F.array_sort(F.array_distinct(F.concat(F.array("nodo_principal"), "origenes", "destinos"))))
               .withColumn("detalle", F.to_json(F.struct(F.size("origenes").alias("n_origenes"), "origenes", "destinos"))))
    else:
        out = (res.select(F.col(f"{p['principal']}.id").alias("nodo_principal"),
                          F.array_sort(F.array_distinct(F.array(*[F.col(f"{v}.id") for v in p["nodos"]]))).alias("nodos"),
                          monto.alias("monto"), desde.alias("fecha_desde"), hasta.alias("fecha_hasta"),
                          F.to_json(F.struct(*[F.struct(F.col(f"{e}.src").alias("src"), F.col(f"{e}.dst").alias("dst"),
                                                        F.col(f"{e}.edge_type").alias("tipo"),
                                                        F.col(f"{e}.subtipo").alias("subtipo"),
                                                        F.col(f"{e}.monto_total").alias("monto")).alias(e)
                                               for e in sorted(p["aristas"])])).alias("detalle")))
    out = (out.withColumn("id_hallazgo", F.sha2(F.concat_ws("|", F.lit(p["codigo"]), F.concat_ws(",", "nodos")), 256).substr(1, 16))
           .groupBy("id_hallazgo").agg(F.first("nodo_principal").alias("nodo_principal"), F.first("nodos").alias("nodos"),
                                       F.max("monto").alias("monto"), F.min("fecha_desde").alias("fecha_desde"),
                                       F.max("fecha_hasta").alias("fecha_hasta"), F.first("detalle").alias("detalle")))
    return out.select("id_hallazgo", F.lit(p["codigo"]).alias("patron"), F.lit(p["titulo"]).alias("titulo"),
                      F.lit(p["tipo"]).alias("tipo"), F.lit(p["descripcion"]).alias("descripcion"), "nodo_principal",
                      "nodos", F.size("nodos").alias("n_nodos"), "monto", "fecha_desde", "fecha_hasta", "detalle")


def detectar_patrones(spark: SparkSession, D: Destino, fecha_ref: str, ventana_dias: int = 90, motor: str = "spark",
                      max_grado: int = 1000, patrones: list[dict] | None = None) -> dict:
    V, E_par, E_dia = grafo_motivos(spark, D, fecha_ref, ventana_dias, max_grado)
    V = V.cache() if not D.en_databricks else V
    resultados, conteos = None, {}
    for p in patrones or PATRONES:
        E = E_dia if p["grano"] == "DIA" else E_par
        res = encontrar(V, E, p["motivo"], p["aristas"], p.get("filtro"), motor)
        h = _hallazgos(res, p)
        resultados = h if resultados is None else resultados.unionByName(h)
    resultados = resultados.withColumn("fecha_deteccion", F.current_date()).withColumn("ventana_dias", F.lit(ventana_dias))
    D.escribir(spark, resultados, "grafo_patrones")
    pat = spark.table(D.t("grafo_patrones"))
    por_nodo = pat.select(F.explode("nodos").alias("node_id"), "id_hallazgo", "patron", "titulo", "tipo", "nodo_principal") \
                  .withColumn("rol", F.when(F.col("node_id") == F.col("nodo_principal"), "principal").otherwise("participante")) \
                  .drop("nodo_principal")
    D.escribir(spark, por_nodo, "grafo_patrones_nodos", cluster_by=["node_id"])
    for r in pat.groupBy("patron").count().collect():
        conteos[r["patron"]] = r["count"]
    return conteos
