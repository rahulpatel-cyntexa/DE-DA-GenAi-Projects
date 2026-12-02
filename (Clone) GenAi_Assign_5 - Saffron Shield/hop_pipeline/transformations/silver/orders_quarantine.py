"""R2 — quarantine: every order that breaks at least one rule, with the id of
every rule it breaks. No quarantined order is in hop.silver.orders because
both tables come from the same orders_evaluated evaluation.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="orders_quarantine",
    comment="Broken orders with every quarantine rule they break",
)
def orders_quarantine():
    return (
        spark.read.table("orders_evaluated")
        .where(F.size("failed_rules") > 0)
        .select("order_id", "failed_rules")
    )
