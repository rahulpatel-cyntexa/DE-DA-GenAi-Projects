"""Silver zones — cleaned & standardized reference data.

Relations: zone_id <- orders.zone_id and dim_restaurant_scd2.zone_id;
zone.city is the zone's city (5 zones per city: 2 core, 2 suburb, 1 outskirts).
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="zones",
    comment="Cleaned zone reference: one row per zone",
)
def zones():
    catalog = spark.conf.get("catalog", "hop")
    bronze = spark.read.table(f"{catalog}.bronze.zones")
    return bronze.select(
        F.trim("zone_id").alias("zone_id"),
        F.trim("city").alias("city"),
        F.lower(F.trim("zone_type")).alias("zone_type"),
    )
