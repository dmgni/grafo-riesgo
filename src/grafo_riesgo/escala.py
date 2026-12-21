"""
Multiplica los datos sinteticos para pruebas de volumen, directamente en Spark.

Cada copia k (k=0..factor-1) recibe IDs con sufijo `_k` (la copia 0 conserva los originales y los
casos demo). Los comercios NO se copian: son compartidos por todas las copias, asi que crecen como
hubs reales (un supermercado con cientos de miles de clientes), que es justo lo que hay que estresar.
Un 5% de las transferencias se redirige a la copia siguiente para que el grafo quede conectado.

factor=20  -> ~120 mil personas, ~14 millones de eventos   (razonable en Free Edition)
factor=200 -> ~1,2 millones de personas, ~140 millones de eventos (entorno de desarrollo del banco)
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .construccion import Destino

COPIAR = {  # tabla: columnas de ID a sufijar
    "clientes": ["rut", "empleador"],
    "transferencias": ["trx_id", "rut_origen", "rut_destino", "device_id"],
    "compras_tarjeta": ["trx_id", "rut"],
    "relaciones_societarias": ["rut_socio", "rut_empresa"],
    "relaciones_familiares": ["rut_1", "rut_2"],
    "sesiones_dispositivo": ["sesion_id", "rut", "device_id"],
    "alertas": ["alerta_id", "rut"],
}


def _suf(col: str, k):
    return F.when(F.col(col).isNull() | (k == 0), F.col(col)).otherwise(F.concat(F.col(col), F.lit("_"), k.cast("string")))


def escalar_sintetico(spark: SparkSession, origen: Destino, destino: Destino, factor: int):
    destino.preparar(spark)
    copias = spark.range(factor).select(F.col("id").alias("k"))
    for tabla, cols in COPIAR.items():
        df = spark.table(origen.t(tabla)).crossJoin(copias)
        k = F.col("k")
        for c in cols:
            if tabla == "transferencias" and c == "rut_destino":
                # 5% de las transferencias cruza a la copia siguiente
                k_dst = F.when(F.abs(F.hash("trx_id")) % 20 == 0, (k + 1) % factor).otherwise(k)
                df = df.withColumn(c, _suf(c, k_dst))
            else:
                df = df.withColumn(c, _suf(c, k))
        destino.escribir(spark, df.drop("k"), tabla, optimizar=False)
        print(f"{destino.t(tabla):50s} x{factor}")
    for tabla in ("comercios", "casos_demo"):
        destino.escribir(spark, spark.table(origen.t(tabla)), tabla, optimizar=False)
