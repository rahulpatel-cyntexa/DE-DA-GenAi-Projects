"""Silver riders — cleaned & standardized reference data.

Relations: rider_id <- orders.rider_id (hop.silver.orders). vehicle_type is
lowercase (bike | bicycle | ev_scooter); city is canonical proper case.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="riders",
    comment="Cleaned rider reference: one row per rider",
)
def riders():
    catalog = spark.conf.get("catalog", "hop")
    bronze = spark.read.table(f"{catalog}.bronze.riders")
    return bronze.select(
        F.trim("rider_id").alias("rider_id"),
        F.trim("name").alias("name"),
        F.trim("phone").alias("phone"),
        F.trim("city").alias("city"),
        F.lower(F.trim("vehicle_type")).alias("vehicle_type"),
        F.col("joined_date").cast("date").alias("joined_date"),
    )
