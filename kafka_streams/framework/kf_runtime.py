"""
Runtime del pipeline: registro de spark y dbutils.

SDP inyecta los globals spark y dbutils SOLO en el archivo fuente principal de
cada pipeline (kafka_ingest.py); los módulos importados no los reciben. El
entrypoint los registra aquí con init() antes de usar el framework, y el resto
de los módulos accede mediante kf_runtime.spark / kf_runtime.dbutils en tiempo
de llamada (nunca en tiempo de import, para no capturar referencias antes del
init).
"""

spark = None
dbutils = None


def init(spark_session, dbutils_session) -> None:
    """Registra las sesiones del pipeline. Lo llama kafka_ingest.py al arrancar."""
    global spark, dbutils
    spark = spark_session
    dbutils = dbutils_session
