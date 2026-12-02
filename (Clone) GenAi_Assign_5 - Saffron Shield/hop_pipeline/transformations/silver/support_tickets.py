"""Silver support tickets — cleaned & standardized.

Relations: order_id -> orders.order_id (every ticket order exists in the
clean orders); customer_id -> customers.customer_id. issue_code is uppercase
(one of the six SOP-01 codes: KITCHEN_DELAY, WRONG_ITEM, RIDER_DELAY,
DAMAGED_IN_TRANSIT, CUSTOMER_UNAVAILABLE, OTHER); channel is lowercase
(email | phone | app_chat).
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="support_tickets",
    comment="Cleaned support tickets: one row per ticket",
)
def support_tickets():
    catalog = spark.conf.get("catalog", "hop")
    bronze = spark.read.table(f"{catalog}.bronze.support_tickets")
    return bronze.select(
        F.trim("ticket_id").alias("ticket_id"),
        F.trim("order_id").alias("order_id"),
        F.trim("customer_id").alias("customer_id"),
        F.col("created_ts").cast("timestamp").alias("created_ts"),
        F.lower(F.trim("channel")).alias("channel"),
        F.trim("description").alias("description"),
        F.upper(F.trim("issue_code")).alias("issue_code"),
    )
