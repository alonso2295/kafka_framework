"""Pipeline session registry. SDP injects the spark/dbutils globals only into the
main source file (kafka_ingest.py); imported modules access them through this
registry at call time, never at import time. See ../../README.md (repository root)
for details."""

spark = None
dbutils = None


def init(spark_session, dbutils_session) -> None:
    """Registers the pipeline sessions. Called by kafka_ingest.py at startup."""
    global spark, dbutils
    spark = spark_session
    dbutils = dbutils_session
