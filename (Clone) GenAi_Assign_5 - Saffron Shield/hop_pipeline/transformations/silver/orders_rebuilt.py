"""R2 — order rebuild: collapse the events of an order into one row.

Binding rules from the assignment Definitions:
- each event time is the earliest event_ts of that event type
- customer, restaurant, zone, delivery class, promise, value and platform
  come from the placed event
- the rider comes from the picked_up or delivered event (picked_up first)
- who cancelled comes from the cancelled event
- status is delivered when there is a delivered event, otherwise cancelled
  when there is a cancelled event
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view(
    name="orders_rebuilt",
    comment="One row per order, every time taken from the event's own clock",
)
def orders_rebuilt():
    ev = spark.read.table("order_events_dedup").select(
        "order_id",
        "event_type",
        "customer_id",
        "restaurant_id",
        "zone_id",
        "delivery_class",
        "order_value",
        "platform",
        "rider_id",
        "cancelled_by",
        F.col("promised_minutes").cast("int").alias("promised_minutes"),
        F.to_timestamp("event_ts").alias("event_time"),
    )

    placed = F.when(F.col("event_type") == "placed", F.col("event_time"))
    accepted = F.when(F.col("event_type") == "accepted", F.col("event_time"))
    picked_up = F.when(F.col("event_type") == "picked_up", F.col("event_time"))
    delivered = F.when(F.col("event_type") == "delivered", F.col("event_time"))
    cancelled = F.when(F.col("event_type") == "cancelled", F.col("event_time"))

    return (
        ev.groupBy("order_id")
        .agg(
            # event times: earliest event_ts of that event type
            F.min(placed).alias("placed_ts"),
            F.min(accepted).alias("accepted_ts"),
            F.min(picked_up).alias("picked_up_ts"),
            F.min(delivered).alias("delivered_ts"),
            F.min(cancelled).alias("cancelled_ts"),
            # attributes from the placed event (earliest placed)
            F.min_by("customer_id", placed).alias("customer_id"),
            F.min_by("restaurant_id", placed).alias("restaurant_id"),
            F.min_by("zone_id", placed).alias("zone_id"),
            F.min_by("delivery_class", placed).alias("delivery_class"),
            F.min_by("promised_minutes", placed).alias("promised_minutes"),
            F.min_by("order_value", placed).alias("order_value"),
            F.min_by("platform", placed).alias("platform"),
            # rider from the picked_up or delivered event (picked_up first)
            F.min_by(
                "rider_id",
                F.when(
                    (F.col("event_type") == "picked_up") & F.col("rider_id").isNotNull(),
                    F.col("event_time"),
                ),
            ).alias("rider_from_pickup"),
            F.min_by(
                "rider_id",
                F.when(
                    (F.col("event_type") == "delivered") & F.col("rider_id").isNotNull(),
                    F.col("event_time"),
                ),
            ).alias("rider_from_delivered"),
            F.min_by("cancelled_by", cancelled).alias("cancelled_by"),
        )
        .withColumn("rider_id", F.coalesce("rider_from_pickup", "rider_from_delivered"))
        .withColumn(
            "status",
            F.when(F.col("delivered_ts").isNotNull(), F.lit("delivered"))
            .when(F.col("cancelled_ts").isNotNull(), F.lit("cancelled")),
        )
        .drop("rider_from_pickup", "rider_from_delivered")
    )
