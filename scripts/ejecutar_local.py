"""
Ejecuta todo el pipeline en Spark local (sin Databricks) y deja las tablas en
./datos_locales/<esquema>.db/<tabla> (parquet). Sirve para desarrollar la app sin
conectarse a un workspace:

    python scripts/ejecutar_local.py
    cd app && GRAFO_BACKEND=local GRAFO_DATA_DIR=../datos_locales/grafo_pla.db python app.py
"""
import os
import sys
import time

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(RAIZ, "src"))

from pyspark.sql import SparkSession  # noqa: E402

from grafo_riesgo.construccion import Destino, pipeline_completo  # noqa: E402
from grafo_riesgo.sintetico import ConfigSintetico, a_spark, generar  # noqa: E402

ESQUEMA = "grafo_pla"


def main():
    t0 = time.time()
    import shutil  # ejecucion local idempotente: parte de cero
    for d in ("datos_locales", "metastore_db"):
        shutil.rmtree(os.path.join(RAIZ, d), ignore_errors=True)
    os.chdir(RAIZ)
    spark = (SparkSession.builder.master("local[2]").appName("grafo_local")
             .config("spark.sql.warehouse.dir", os.path.join(RAIZ, "datos_locales"))
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.driver.memory", "3g")
             .config("spark.sql.session.timeZone", "America/Santiago")
             .config("spark.sql.ansi.enabled", "true")  # igual que serverless en Databricks
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    D = Destino(catalogo=None, esquema=ESQUEMA, en_databricks=False)
    D.preparar(spark)

    print("Generando datos sinteticos...")
    dfs = generar(ConfigSintetico())
    for nombre, pdf in dfs.items():
        a_spark(spark, pdf, nombre).write.mode("overwrite").saveAsTable(D.t(nombre))
        print(f"  {nombre:26s} {len(pdf):>9,d}")

    print("Construyendo multigrafo (completo)...")
    info = pipeline_completo(spark, D, modo="completo")
    print(info)
    conteos = {t: spark.table(D.t(t)).count() for t in ("grafo_aristas", "grafo_detalle_eventos")}
    sumas = spark.table(D.t("grafo_aristas")).groupBy("grano").agg({"monto_total": "sum", "n_ops": "sum"}).collect()

    print("Reproceso incremental (debe dejar exactamente lo mismo)...")
    info = pipeline_completo(spark, D, modo="incremental", dias_reproceso=3)
    print(info)
    for t, n in conteos.items():
        n2 = spark.table(D.t(t)).count()
        assert n == n2, f"incremental cambio {t}: {n} -> {n2}"
    sumas2 = spark.table(D.t("grafo_aristas")).groupBy("grano").agg({"monto_total": "sum", "n_ops": "sum"}).collect()
    assert sorted(map(tuple, sumas)) == sorted(map(tuple, sumas2)), "incremental cambio montos"
    print("  incremental OK: mismas filas y montos")

    print("Patrones detectados vs casos plantados:")
    casos = {r["caso"]: set(r["involucrados"].split(",")) for r in spark.table(D.t("grafo_casos_demo")).collect()}
    for r in spark.table(D.t("grafo_patrones")).groupBy("patron").agg({"*": "count"}).collect():
        print(f"  {r['patron']:24s} {r['count(1)']:>5d} hallazgos")
    for h in spark.table(D.t("grafo_patrones")).collect():
        en = [c for c, inv in casos.items() if set(h["nodos"]) <= inv]
        if en:
            print(f"  ✓ {h['patron']:24s} -> caso {en[0]} ({h['n_nodos']} nodos)")
    for t in ("grafo_nodos", "grafo_aristas", "grafo_adyacencia", "grafo_detalle_eventos"):
        print(f"  {t:26s} {spark.table(D.t(t)).count():>9,d}")
    print(f"Listo en {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
