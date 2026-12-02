"""R3 — restaurant SCD2 history.

Auto CDC builds the full history of every restaurant keyed by restaurant_id,
sequenced by op_ts (the feed arrives out of order, the sequence fixes it).
SCD type 2 produces __START_AT / __END_AT validity windows:
- a version is valid from __START_AT up to but not including __END_AT
- the still-open version has a null __END_AT
INSERT and UPDATE events are upserts; the feed has no deletes.
"""
from pyspark import pipelines as dp


dp.create_streaming_table(
    name="dim_restaurant_scd2",
    comment="Restaurant history: one row per version, __START_AT / __END_AT validity",
)

dp.create_auto_cdc_flow(
    target="dim_restaurant_scd2",
    source="restaurants_cdc_clean",
    keys=["restaurant_id"],
    sequence_by="op_ts",
    stored_as_scd_type=2,
    except_column_list=["op", "op_ts"],
)
