"""Silver customers — cleaned & standardized reference data.

Relations: customer_id <- orders.customer_id (hop.silver.orders) and
support_tickets.customer_id. city is the canonical proper-case name of one of
the 5 cities; tier is lowercase (free | hop_plus | hop_pro); email is
lowercase-trimmed; phone keeps its canonical +91 format. _rescued_data from
bronze is dropped.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="customers",
    comment="Cleaned customer reference: one row per customer",
)
def customers():
    catalog = spark.conf.get("catalog", "hop")
    bronze = spark.read.table(f"{catalog}.bronze.customers")
    return bronze.select(
        F.trim("customer_id").alias("customer_id"),
        F.trim("name").alias("name"),
        F.lower(F.trim("email")).alias("email"),
        F.trim("phone").alias("phone"),
        F.trim("city").alias("city"),
        F.lower(F.trim("tier")).alias("tier"),
        F.col("signup_date").cast("date").alias("signup_date"),
    )
