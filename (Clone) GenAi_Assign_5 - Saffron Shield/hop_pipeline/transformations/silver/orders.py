"""R2 — clean orders: one row per order that breaks no quarantine rule.
Facts only; no decision columns.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="orders",
    comment="One row per clean order (breaks no quarantine rule)",
)
def orders():
    return (
        spark.read.table("orders_evaluated")
        .where(F.size("failed_rules") == 0)
        .select(
            "order_id",
            "status",
            "customer_id",
            "restaurant_id",
            "zone_id",
            "delivery_class",
            "promised_minutes",
            "order_value",
            "platform",
            "rider_id",
            "cancelled_by",
            "placed_ts",
            "accepted_ts",
            "picked_up_ts",
            "delivered_ts",
            "cancelled_ts",
        )
    )
