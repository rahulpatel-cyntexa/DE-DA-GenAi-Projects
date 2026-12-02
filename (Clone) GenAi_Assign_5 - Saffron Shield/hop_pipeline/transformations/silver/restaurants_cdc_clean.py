"""R3 — clean the restaurant CDC feed before Auto CDC processing.

The feed arrives out of order; op_ts (STRING in bronze) is cast to TIMESTAMP
here so it can order the history. op is kept for the flow metadata only and
is excluded from the target.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view(
    name="restaurants_cdc_clean",
    comment="CDC feed with op_ts cast to timestamp",
)
def restaurants_cdc_clean():
    catalog = spark.conf.get("catalog", "hop")
    return (
        spark.readStream.table(f"{catalog}.bronze.restaurants_cdc")
        .select(
            "restaurant_id",
            "name",
            "cuisine",
            "zone_id",
            "rating",
            "is_active",
            "op",
            F.to_timestamp("op_ts").alias("op_ts"),
        )
    )
