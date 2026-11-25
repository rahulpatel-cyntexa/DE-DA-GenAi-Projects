from pyspark.sql import Window
from pyspark.sql.functions import *

FROZEN_DATE   = "2026-06-30"
SEQUENCE_COLS = ["submitted_ts", "_ingest_ts"]      # latest version ka order
RULES      = ["Q-A", "Q-B", "Q-C", "Q-D", "Q-E"]
RULE_FLAGS = ["passes_q_a", "passes_q_b", "passes_q_c", "passes_q_d", "passes_q_e"]


def ok(cond):
    """NULL ka matlab fail."""
    return coalesce(cond, lit(False))


def sequence_key():
    """Pipeline ke create_auto_cdc_flow me sequence_by ke liye."""
    return struct(*[col(c) for c in SEQUENCE_COLS])


def dedupe_latest(df):
    """Per claim_id latest submitted_ts (tie me _ingest_ts). Pipeline wala same order."""
    w = Window.partitionBy("claim_id").orderBy(*[col(c).desc() for c in SEQUENCE_COLS])
    return df.withColumn("_rn", row_number().over(w)).filter(col("_rn") == 1).drop("_rn")


def add_rule_flags(df):
    """df me _member_found aur _hospital_found pehle se joined hone chahiye."""
    status_ok = (when(col("status") == "submitted",
                      col("approved_amount").isNull() & col("settled_ts").isNull())
                 .when(col("status") == "approved",
                      col("approved_amount").isNotNull() & col("rejection_code").isNull())
                 .when(col("status") == "rejected",
                      col("rejection_code").isNotNull() &
                      (col("approved_amount").isNull() | (col("approved_amount") == 0)))
                 .when(col("status") == "settled",
                      col("settled_ts").isNotNull() & col("approved_amount").isNotNull())
                 .otherwise(lit(False)))

    return (df
        .withColumn("passes_q_a", ok(col("_member_found").isNotNull() & col("_hospital_found").isNotNull()))
        .withColumn("passes_q_b", ok(
              col("admission_date").isNotNull() & col("discharge_date").isNotNull()
            & (col("discharge_date") >= col("admission_date"))
            & (col("admission_date") <= lit(FROZEN_DATE).cast("date"))
            & (col("settled_ts").isNull() | (col("settled_ts") >= col("submitted_ts")))))
        .withColumn("passes_q_c", ok(
              (col("billed_amount") > 0) & (col("room_rent_per_day") >= 0)
            & (col("approved_amount").isNull() |
               ((col("approved_amount") >= 0) & (col("approved_amount") <= col("billed_amount"))))))
        .withColumn("passes_q_d", ok(status_ok))
        .withColumn("passes_q_e", ok(
              (col("room_days") == datediff(col("discharge_date"), col("admission_date")))
            | ((col("admission_date") == col("discharge_date")) & (col("room_days") == 1))))
        .drop("_member_found", "_hospital_found"))


def failed_rules_expr():
    """failed_rules ARRAY<STRING>, flags wale df par use hota hai."""
    return array_compact(array(*[when(~col(f), lit(r)) for f, r in zip(RULE_FLAGS, RULES)]))