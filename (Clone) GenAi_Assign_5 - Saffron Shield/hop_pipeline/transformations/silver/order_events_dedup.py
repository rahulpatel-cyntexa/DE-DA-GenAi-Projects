"""R2 — dedup: one row per event_id, the first occurrence kept.

The bronze table keeps every line, duplicates included (by design). This
materialized view collapses duplicates by event_id so the order rebuild below
cannot be distorted by repeated events. All bronze columns are preserved.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


@dp.materialized_view(
    name="order_events_dedup",
    comment="One row per event_id (first occurrence), columns of hop.bronze.order_events",
)
def order_events_dedup():
    catalog = spark.conf.get("catalog", "hop")
    bronze = spark.read.table(f"{catalog}.bronze.order_events")
    w = Window.partitionBy("event_id").orderBy(
        F.col("event_ts").asc(),
        F.col("_ingest_ts").asc(),
        F.col("_source_file").asc(),
    )
    return (
        bronze.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
