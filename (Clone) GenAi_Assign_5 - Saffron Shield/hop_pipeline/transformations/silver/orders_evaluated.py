"""R2 — quarantine rule evaluation (Q-A .. Q-D).

Every order is evaluated against all four rules; failed_rules lists every
rule the order breaks. Orders with an empty list are clean; the rest go to
hop.silver.orders_quarantine. Rules are null-safe: a comparison an event
needs is simply not broken when the event is missing.

Q-A unknown reference: the customer is not in the customers file, or the
    restaurant is not in the restaurant feed, or the zone is not in the
    zones file, or a rider is named who is not in the riders file.
Q-B terminal state: the order does not have exactly one of a delivered or a
    cancelled event.
Q-C clock runs backwards: accepted before placed, or picked up before
    accepted, or delivered before picked up.
Q-D bad values: the order value is zero or less, or the delivery class is not
    instant or standard, or an instant order whose promise is not 10 minutes,
    or a standard order whose promise is not 30, 35, 40 or 45 minutes.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view(
    name="orders_evaluated",
    comment="Rebuilt orders with failed_rules listing every broken quarantine rule",
)
def orders_evaluated():
    df = spark.read.table("orders_rebuilt")

    # reference checks read the cleaned silver tables (pipeline datasets),
    # not bronze: customers/riders/zones MVs and the SCD2 history for
    # restaurants (every restaurant that ever existed in the feed)
    known_customers = spark.read.table("customers").select(
        F.col("customer_id").alias("ref_customer_id")
    )
    known_restaurants = (
        spark.read.table("dim_restaurant_scd2")
        .select(F.col("restaurant_id").alias("ref_restaurant_id"))
        .distinct()
    )
    known_zones = spark.read.table("zones").select(
        F.col("zone_id").alias("ref_zone_id")
    )
    known_riders = spark.read.table("riders").select(
        F.col("rider_id").alias("ref_rider_id")
    )

    df = df.join(
        known_customers,
        df["customer_id"] == F.col("ref_customer_id"),
        "left",
    )
    df = df.join(
        known_restaurants,
        df["restaurant_id"] == F.col("ref_restaurant_id"),
        "left",
    )
    df = df.join(
        known_zones,
        df["zone_id"] == F.col("ref_zone_id"),
        "left",
    )
    df = df.join(
        known_riders,
        df["rider_id"] == F.col("ref_rider_id"),
        "left",
    )

    # Q-A: unknown reference
    q_a = (
        F.col("ref_customer_id").isNull()
        | F.col("ref_restaurant_id").isNull()
        | F.col("ref_zone_id").isNull()
        | (F.col("rider_id").isNotNull() & F.col("ref_rider_id").isNull())
    )

    # Q-B: not exactly one of a delivered or a cancelled event
    has_delivered = F.col("delivered_ts").isNotNull()
    has_cancelled = F.col("cancelled_ts").isNotNull()
    q_b = ~(has_delivered != has_cancelled)

    # Q-C: clock runs backwards (only when both events exist)
    q_c = (
        F.coalesce(F.col("accepted_ts") < F.col("placed_ts"), F.lit(False))
        | F.coalesce(F.col("picked_up_ts") < F.col("accepted_ts"), F.lit(False))
        | F.coalesce(F.col("delivered_ts") < F.col("picked_up_ts"), F.lit(False))
    )

    # Q-D: bad values
    q_d = (
        F.coalesce(F.col("order_value") <= F.lit(0.0), F.lit(False))
        | F.col("delivery_class").isNull()
        | ~F.coalesce(
            F.col("delivery_class").isin("instant", "standard"), F.lit(False)
        )
        | (
            (F.col("delivery_class") == "instant")
            & (F.col("promised_minutes").isNull() | (F.col("promised_minutes") != 10))
        )
        | (
            (F.col("delivery_class") == "standard")
            & (
                F.col("promised_minutes").isNull()
                | ~F.col("promised_minutes").isin(30, 35, 40, 45)
            )
        )
    )

    return df.withColumn(
        "failed_rules",
        F.array_compact(
            F.array(
                F.when(q_a, F.lit("Q-A")),
                F.when(q_b, F.lit("Q-B")),
                F.when(q_c, F.lit("Q-C")),
                F.when(q_d, F.lit("Q-D")),
            )
        ),
    )
