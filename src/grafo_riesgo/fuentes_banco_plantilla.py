"""
PLANTILLA para conectar el multigrafo a las tablas reales del banco.

Copiar este archivo, reemplazar los nombres de tablas y columnas marcados con <<...>> y pasar
la clase al pipeline:

    from grafo_riesgo.fuentes_banco_plantilla import FuentesBanco
    pipeline_completo(spark, D, fuentes=FuentesBanco(spark, cat_fuente="<<catalogo_productivo>>"),
                      modo="incremental", motor_metricas="graphframes", max_vecinos_indice=500)

Reglas del contrato (ver construccion.Fuentes):
* Los ID de personas y empresas deben ser el RUT normalizado "NNNNNNNN-D" (sin puntos, DV en
  mayuscula). Asi el analista puede pegar el RUT tal cual en la app.
* Los ID de dispositivos y comercios llevan prefijo ("DEV-", "COM-") para no chocar con RUT.
* Las transferencias se modelan entre RUT (titulares), no entre cuentas: si se necesita el
  nivel cuenta, agregar cuentas como otro tipo de nodo (edge_type TITULAR_DE).
* Transferencias a otros bancos: el RUT destino viene en la TEF; el banco destino va al detalle.
* Mantener filtros de periodo (p.ej. ultimos 13 meses) para acotar volumen.
"""
from pyspark.sql import DataFrame, SparkSession

from .construccion import Fuentes


# Normalizacion de RUT en SQL (si la fuente trae numero y DV separados, usar concat(numero, '-', upper(dv))):
#   upper(regexp_replace(rut_fuente, '[. ]', ''))
RUT_SQL = "upper(regexp_replace({col}, '[. ]', ''))"


class FuentesBanco(Fuentes):
    def __init__(self, spark: SparkSession, cat_fuente: str, meses: int = 13):
        self.spark, self.cat, self.meses = spark, cat_fuente, meses

    def _sql(self, q: str) -> DataFrame:
        return self.spark.sql(q.replace("{cat}", self.cat).replace("{meses}", str(self.meses)))

    # ------------------------------------------------------------------ eventos
    def eventos(self, desde: str | None = None) -> DataFrame:
        # en la carga incremental `desde` llega como 'yyyy-mm-dd': filtrar por la columna de particion
        # de cada fuente para que Spark lea solo los dias nuevos
        f = f"AND <<fecha_particion>> >= DATE '{desde}'" if desde else ""
        trf = self._sql("""
            SELECT <<rut_ordenante>>  AS src_id,
                   <<rut_beneficiario>> AS dst_id,
                   'TRANSFERENCIA' AS edge_type, '' AS subtipo,
                   <<fecha_hora_operacion>> AS fecha_hora,
                   CAST(<<monto_clp>> AS DOUBLE) AS monto,
                   <<canal>> AS canal,
                   to_json(named_struct('trx_id', <<id_operacion>>, 'banco_destino', <<banco_destino>>,
                                        'device_id', <<id_dispositivo>>)) AS detalle
            FROM {cat}.<<esquema>>.<<tabla_transferencias>>
            WHERE <<fecha_operacion>> >= add_months(current_date(), -{meses})
              AND <<estado>> = 'APROBADA' {f}
        """.replace("{f}", f))
        compras = self._sql("""
            SELECT <<rut_titular>> AS src_id,
                   concat('COM-', <<codigo_comercio>>) AS dst_id,
                   CASE WHEN <<producto>> = 'CREDITO' THEN 'COMPRA_TC' ELSE 'COMPRA_TD' END AS edge_type,
                   '' AS subtipo,
                   <<fecha_hora_autorizacion>> AS fecha_hora,
                   CAST(<<monto_clp>> AS DOUBLE) AS monto,
                   <<modo_entrada>> AS canal,   -- chip, contactless, ecommerce...
                   to_json(named_struct('trx_id', <<id_autorizacion>>, 'mcc', <<mcc>>, 'pais', <<pais_comercio>>)) AS detalle
            FROM {cat}.<<esquema>>.<<tabla_autorizaciones_tarjeta>>
            WHERE <<fecha>> >= add_months(current_date(), -{meses}) AND <<respuesta>> = '00' {f}
        """.replace("{f}", f))
        sesiones = self._sql("""
            SELECT <<rut_cliente>> AS src_id,
                   concat('DEV-', <<device_fingerprint>>) AS dst_id,
                   'DISPOSITIVO' AS edge_type, '' AS subtipo,
                   <<fecha_hora_login>> AS fecha_hora,
                   CAST(NULL AS DOUBLE) AS monto,
                   <<canal>> AS canal,
                   to_json(named_struct('sesion_id', <<id_sesion>>, 'ip', <<ip>>,
                                        'tipo_dispositivo', <<tipo>>, 'sistema_operativo', <<so>>)) AS detalle
            FROM {cat}.<<esquema>>.<<tabla_logins>>
            WHERE <<fecha>> >= add_months(current_date(), -{meses}) AND <<login_exitoso>> {f}
        """.replace("{f}", f))
        return trf.unionByName(compras).unionByName(sesiones)

    # ------------------------------------------------------------------ relaciones estructurales
    def relaciones(self) -> DataFrame:
        soc = self._sql("""
            SELECT <<rut_socio>> AS src_id, <<rut_sociedad>> AS dst_id, 'SOCIETARIA' AS edge_type,
                   <<rol>> AS subtipo,                      -- SOCIO, REPRESENTANTE_LEGAL, DIRECTOR, APODERADO
                   CAST(<<fecha_inicio>> AS DATE) AS fecha_desde,
                   COALESCE(CAST(<<fecha_termino>> AS DATE), DATE '9999-12-31') AS fecha_hasta,
                   to_json(named_struct('rol', <<rol>>, 'pct_participacion', <<pct>>)) AS attrs
            FROM {cat}.<<esquema>>.<<tabla_malla_societaria>>
        """)
        fam = self._sql("""
            SELECT least(<<rut_a>>, <<rut_b>>) AS src_id, greatest(<<rut_a>>, <<rut_b>>) AS dst_id,
                   'FAMILIAR' AS edge_type, <<parentesco>> AS subtipo,
                   DATE '1900-01-01' AS fecha_desde, DATE '9999-12-31' AS fecha_hasta,
                   to_json(named_struct('parentesco', <<parentesco>>, 'fuente', <<fuente>>)) AS attrs
            FROM {cat}.<<esquema>>.<<tabla_vinculos_familiares>>
        """)
        return soc.unionByName(fam)

    # ------------------------------------------------------------------ atributos
    def clientes(self) -> DataFrame:
        return self._sql("""
            SELECT <<rut>> AS rut, <<tipo_persona>> AS tipo_persona, <<nombre_o_razon_social>> AS nombre,
                   <<es_cliente_vigente>> AS es_cliente, <<fecha_nacimiento_o_constitucion>> AS fecha_nacimiento,
                   <<fecha_alta>> AS fecha_alta, <<segmento>> AS segmento, <<comuna>> AS comuna, <<region>> AS region,
                   <<actividad_economica>> AS actividad, <<renta_estimada>> AS renta_estimada,
                   <<es_pep>> AS es_pep, <<en_listas>> AS en_lista_restrictiva
            FROM {cat}.<<esquema>>.<<tabla_clientes>>
        """)

    def comercios(self) -> DataFrame:
        return self._sql("""
            SELECT concat('COM-', <<codigo_comercio>>) AS comercio_id, <<nombre_fantasia>> AS nombre,
                   <<rubro>> AS rubro, <<mcc>> AS mcc,
                   CASE WHEN <<mcc>> IN ('6051', '7995', '6211') THEN 'alto'
                        WHEN <<mcc>> IN ('5732', '5944') THEN 'medio' ELSE 'bajo' END AS riesgo_rubro,
                   <<comuna>> AS comuna, <<region>> AS region
            FROM {cat}.<<esquema>>.<<tabla_comercios>>
        """)

    def alertas(self) -> DataFrame:
        return self._sql("""
            SELECT <<rut>> AS rut, <<tipo_alerta>> AS tipo, <<estado>> AS estado
            FROM {cat}.<<esquema>>.<<tabla_alertas_monitoreo>>
        """)
