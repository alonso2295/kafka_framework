"""
Pipeline runtime: spark and dbutils registry.

SDP injects the spark and dbutils globals ONLY into the main source file of
each pipeline (kafka_ingest.py); imported modules do not receive them. The
entrypoint registers them here with init() before using the framework, and the
rest of the modules access them via kf_runtime.spark / kf_runtime.dbutils at
call time (never at import time, to avoid capturing references before init).
"""

spark = None
dbutils = None


def init(spark_session, dbutils_session) -> None:
    """Registers the pipeline sessions. Called by kafka_ingest.py at startup."""
    global spark, dbutils
    spark = spark_session
    dbutils = dbutils_session
