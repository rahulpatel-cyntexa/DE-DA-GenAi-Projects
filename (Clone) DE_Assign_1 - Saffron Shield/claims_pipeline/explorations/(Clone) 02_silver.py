import dlt
from pyspark.sql import DataFrame
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from pyspark.sql.types import StringType


CATALOG = spark.conf.get("catalog", "claims")

# ---------- helpers ----------
def get_expect_column():
    """Meta columns to drop from the silver tables."""
    return ["_ingest_ts", "_source_file"]

def clean(c):
    """trim a text column; blank string becomes NULL."""
    return when(trim(col(c)) == "", lit(None)).otherwise(trim(col(c)))

def get_failed_rules(rules: dict):
    """rules = {name: SQL condition that must be TRUE}. A NULL result counts as a fail."""
    return array_compact(array(*[
        when(~coalesce(expr(cond), lit(False)), lit(name))
        for name, cond in rules.items()]))

# latest version wins: newest ingest time, file name breaks ties
LATEST = struct(col("_ingest_ts"), col("_source_file"))


# =====================================================================
# PLANS
# =====================================================================
PLANS_RULES = {
    "plan_code_present": "plan_code IS NOT NULL",
    "plan_family_valid": "plan_family IN ('individual','group','senior')",
    "sum_insured_pos":   "sum_insured > 0",
    "rent_cap_pos":      "room_rent_cap_per_day > 0",
    "copay_in_range":    "copay_pct BETWEEN 0 AND 100",
    "waiting_nonneg":    "ped_waiting_months >= 0 AND initial_waiting_days >= 0",
    "premium_pos":       "annual_premium > 0",
}

@dlt.view(name="plans_checked")
@dlt.expect_all(PLANS_RULES)                       # warn-only, shows in Data Quality tab
def plans_checked():
    df = (spark.readStream.table(f"{CATALOG}.bronze.plans")
          .drop("_rescued_data")
          .withColumn("plan_code",   clean("plan_code"))
          .withColumn("plan_family", lower(clean("plan_family")))
          .withColumn("sum_insured",           col("sum_insured").cast("decimal(12,2)"))
          .withColumn("room_rent_cap_per_day", col("room_rent_cap_per_day").cast("decimal(12,2)"))
          .withColumn("copay_pct",             col("copay_pct").cast("double"))
          .withColumn("ped_waiting_months",    col("ped_waiting_months").cast("int"))
          .withColumn("initial_waiting_days",  col("initial_waiting_days").cast("int"))
          .withColumn("annual_premium",        col("annual_premium").cast("decimal(12,2)")))
    return df.withColumn("failed_rules", get_failed_rules(PLANS_RULES))

@dlt.table(name=f"{CATALOG}.silver.plans_quarantine",
           comment="plans rows that failed at least one rule")
def plans_quarantine():
    return dlt.read_stream("plans_checked").filter(size("failed_rules") > 0)

@dlt.view(name="plans_valid")
def plans_valid():
    return dlt.read_stream("plans_checked").filter(size("failed_rules") == 0).drop("failed_rules")

dlt.create_streaming_table(f"{CATALOG}.silver.plans")
dlt.create_auto_cdc_flow(
    target=f"{CATALOG}.silver.plans",
    source="plans_valid",
    keys=["plan_code"],
    sequence_by=LATEST,
    except_column_list=get_expect_column(),
    stored_as_scd_type=1)


# =====================================================================
# HOSPITALS
# =====================================================================
HOSPITALS_RULES = {
    "hospital_id_present": "hospital_id IS NOT NULL",
    "name_present":        "name IS NOT NULL",
    "city_present":        "city IS NOT NULL",
    "city_tier_present":   "city_tier IS NOT NULL",
    "state_present":       "state IS NOT NULL",
}

@dlt.view(name="hospitals_checked")
@dlt.expect_all(HOSPITALS_RULES)
def hospitals_checked():
    df = (spark.readStream.table(f"{CATALOG}.bronze.hospitals")
          .drop("_rescued_data")
          .withColumn("hospital_id", clean("hospital_id"))
          .withColumn("name",        clean("name"))
          .withColumn("city",        clean("city"))
          .withColumn("city_tier",   clean("city_tier"))
          .withColumn("state",       clean("state")))
    return df.withColumn("failed_rules", get_failed_rules(HOSPITALS_RULES))

@dlt.table(name=f"{CATALOG}.silver.hospitals_quarantine",
           comment="hospitals rows that failed at least one rule")
def hospitals_quarantine():
    return dlt.read_stream("hospitals_checked").filter(size("failed_rules") > 0)

@dlt.view(name="hospitals_valid")
def hospitals_valid():
    return dlt.read_stream("hospitals_checked").filter(size("failed_rules") == 0).drop("failed_rules")

dlt.create_streaming_table(f"{CATALOG}.silver.hospitals")
dlt.create_auto_cdc_flow(
    target=f"{CATALOG}.silver.hospitals",
    source="hospitals_valid",
    keys=["hospital_id"],
    sequence_by=LATEST,
    except_column_list=get_expect_column(),
    stored_as_scd_type=1)


# =====================================================================
# MEMBERS
# =====================================================================
MEMBERS_RULES = {
    "member_id_present":   "member_id IS NOT NULL",
    "name_present":        "name IS NOT NULL",
    "dob_valid":           "dob IS NOT NULL AND dob <= DATE'2026-06-30'",
    "gender_present":      "gender IS NOT NULL",
    "email_valid":         "email LIKE '%@%'",
    "national_id_present": "national_id IS NOT NULL",
    "phone_present":       "phone IS NOT NULL",
}

@dlt.view(name="members_checked")
@dlt.expect_all(MEMBERS_RULES)
def members_checked():
    df = (spark.readStream.table(f"{CATALOG}.bronze.members")
          .drop("_rescued_data")
          .withColumn("member_id",   clean("member_id"))
          .withColumn("name",        clean("name"))
          .withColumn("dob",         to_date(clean("dob")))
          .withColumn("gender",      clean("gender"))
          .withColumn("city",        clean("city"))
          .withColumn("state",       clean("state"))
          .withColumn("national_id", clean("national_id"))
          .withColumn("phone",       clean("phone"))
          .withColumn("email",       lower(clean("email"))))
    return df.withColumn("failed_rules", get_failed_rules(MEMBERS_RULES))

@dlt.table(name=f"{CATALOG}.silver.members_quarantine",
           comment="members rows that failed at least one rule")
def members_quarantine():
    return dlt.read_stream("members_checked").filter(size("failed_rules") > 0)

@dlt.view(name="members_valid")
def members_valid():
    return dlt.read_stream("members_checked").filter(size("failed_rules") == 0).drop("failed_rules")

dlt.create_streaming_table(f"{CATALOG}.silver.members")
dlt.create_auto_cdc_flow(
    target=f"{CATALOG}.silver.members",
    source="members_valid",
    keys=["member_id"],
    sequence_by=LATEST,
    except_column_list=get_expect_column(),
    stored_as_scd_type=1)

    # =====================================================================
# HOSPITAL NETWORK HISTORY
# =====================================================================
NETWORK_RULES = {
    "hospital_id_present": "hospital_id IS NOT NULL",
    "network_from_valid":  "network_from IS NOT NULL",
    "network_to_parsable": "network_to IS NOT NULL OR network_to_raw IS NULL",
    "interval_order":      "network_to IS NULL OR network_to >= network_from",
    "hospital_exists":     "_hospital_found IS NOT NULL",
}

@dlt.view(name="network_checked")
@dlt.expect_all(NETWORK_RULES)
def network_checked():
    hospitals = (spark.read.table(f"{CATALOG}.silver.hospitals")
                 .select("hospital_id").distinct()
                 .withColumn("_hospital_found", lit(True)))

    df = (spark.readStream.table(f"{CATALOG}.bronze.hospital_network_history")
          .drop("_rescued_data")
          .withColumn("hospital_id",    clean("hospital_id"))
          .withColumn("network_to_raw", clean("network_to"))               # blank -> NULL
          .withColumn("network_from",   to_date(clean("network_from")))
          .withColumn("network_to",     to_date(col("network_to_raw")))
          .join(hospitals, "hospital_id", "left"))                        # stream-static join
    return df.withColumn("failed_rules", get_failed_rules(NETWORK_RULES))

@dlt.table(name=f"{CATALOG}.silver.hospital_network_history_quarantine",
           comment="network rows that failed at least one rule")
def network_quarantine():
    return dlt.read_stream("network_checked").filter(size("failed_rules") > 0)

@dlt.view(name="network_valid")
def network_valid():
    return dlt.read_stream("network_checked").filter(size("failed_rules") == 0).drop("failed_rules")

dlt.create_streaming_table(f"{CATALOG}.silver.hospital_network_history")
dlt.create_auto_cdc_flow(
    target=f"{CATALOG}.silver.hospital_network_history",
    source="network_valid",
    keys=["hospital_id", "network_from"],
    sequence_by=LATEST,
    except_column_list=get_expect_column() + ["network_to_raw", "_hospital_found"],
    stored_as_scd_type=1)

# =====================================================================
# POLICY CHANGES -> SCD2
# =====================================================================
POLICY_RULES = {
    "member_id_present":     "member_id IS NOT NULL",
    "policy_id_present":     "policy_id IS NOT NULL",
    "op_valid":              "op IN ('INSERT','UPDATE','DELETE')",
    "op_ts_valid":           "op_ts IS NOT NULL",
    "effective_from_valid":  "op = 'DELETE' OR effective_from IS NOT NULL",
    "plan_code_present":     "op = 'DELETE' OR plan_code IS NOT NULL",
    "plan_code_known":       "op = 'DELETE' OR _plan_found IS NOT NULL",
    "member_known":          "_member_found IS NOT NULL",
}

@dlt.view(name="policy_checked")
@dlt.expect_all(POLICY_RULES)
def policy_checked():
    plans   = (spark.read.table(f"{CATALOG}.silver.plans")
               .select("plan_code").distinct().withColumn("_plan_found", lit(True)))
    members = (spark.read.table(f"{CATALOG}.silver.members")
               .select("member_id").distinct().withColumn("_member_found", lit(True)))

    df = (spark.readStream.table(f"{CATALOG}.bronze.policy_change")
          .drop("_rescued_data")
          .withColumn("member_id",      clean("member_id"))
          .withColumn("policy_id",      clean("policy_id"))
          .withColumn("plan_code",      clean("plan_code"))
          .withColumn("op",             upper(clean("op")))
          .withColumn("effective_from", to_date(clean("effective_from")))
          .withColumn("op_ts",          to_timestamp(clean("op_ts")))
          .join(plans,   "plan_code",  "left")                 # stream-static joins
          .join(members, "member_id",  "left"))
    return df.withColumn("failed_rules", get_failed_rules(POLICY_RULES))

@dlt.table(name=f"{CATALOG}.silver.policy_changes_quarantine",
           comment="policy events that failed at least one rule")
def policy_quarantine():
    return dlt.read_stream("policy_checked").filter(size("failed_rules") > 0)

@dlt.view(name="policy_valid")
def policy_valid():
    return dlt.read_stream("policy_checked").filter(size("failed_rules") == 0).drop("failed_rules")

dlt.create_streaming_table(f"{CATALOG}.silver.policy_change")
dlt.create_auto_cdc_flow(
    target=f"{CATALOG}.silver.policy_change",
    source="policy_valid",
    keys=["member_id"],
    sequence_by=struct(col("op_ts"), col("_ingest_ts")),   # event time pehle, ingest sirf tie-break
    apply_as_deletes=expr("op = 'DELETE'"),
    except_column_list=get_expect_column() + ["op", "op_ts", "_plan_found", "_member_found"],
    stored_as_scd_type=2)

# ========================
# Claims 
# =========================

FROZEN_DATE   = "2026-06-30"
MEMBERS_TBL   = f"{CATALOG}.silver.members"       # Q-A ke liye, apne asli table se match karo
HOSPITALS_TBL = f"{CATALOG}.silver.hospitals"

CLAIM_COLS = ["claim_id","member_id","policy_id","hospital_id","admission_date","discharge_date",
              "diagnosis_code","procedure_code","is_pre_existing","claim_type","billed_amount",
              "room_rent_per_day","room_days","pre_auth_id","submitted_ts","status",
              "approved_amount","rejection_code","settled_ts","channel","_source_file","_ingest_ts"]

def clean(c):
    return when(trim(col(c)) == "", lit(None)).otherwise(trim(col(c)))

def ok(cond):                      # NULL ka matlab fail
    return coalesce(cond, lit(False))


# ---------- 1. typed stream ----------
@dlt.view(name="claims_typed")
def claims_typed():
    df = spark.readStream.table(f"{CATALOG}.bronze.claims").drop("_rescued_data")
    if "channel" not in df.columns:                      # batch 005 se pehle channel nahi hota
        df = df.withColumn("channel", lit(None).cast("string"))
    return df.select(
        clean("claim_id").alias("claim_id"),
        clean("member_id").alias("member_id"),
        clean("policy_id").alias("policy_id"),
        clean("hospital_id").alias("hospital_id"),
        to_date(clean("admission_date")).alias("admission_date"),
        to_date(clean("discharge_date")).alias("discharge_date"),
        clean("diagnosis_code").alias("diagnosis_code"),
        clean("procedure_code").alias("procedure_code"),
        clean("is_pre_existing").cast("boolean").alias("is_pre_existing"),
        clean("claim_type").alias("claim_type"),
        col("billed_amount").cast("decimal(12,2)").alias("billed_amount"),
        col("room_rent_per_day").cast("decimal(12,2)").alias("room_rent_per_day"),
        col("room_days").cast("int").alias("room_days"),
        clean("pre_auth_id").alias("pre_auth_id"),
        to_timestamp(clean("submitted_ts")).alias("submitted_ts"),
        lower(clean("status")).alias("status"),
        col("approved_amount").cast("decimal(12,2)").alias("approved_amount"),
        clean("rejection_code").alias("rejection_code"),
        to_timestamp(clean("settled_ts")).alias("settled_ts"),
        clean("channel").alias("channel"),
        col("_source_file"),
        col("_ingest_ts"))


# ---------- 2. SCD1: har claim_id ka latest version ----------
dlt.create_streaming_table(f"{CATALOG}.silver.claims_latest")
dlt.create_auto_cdc_flow(
    target=f"{CATALOG}.silver.claims_latest",
    source="claims_typed",
    keys=["claim_id"],
    sequence_by=struct(col("submitted_ts"), col("_ingest_ts")),   # latest submitted_ts, tie me ingest time
    stored_as_scd_type=1)


# ---------- 3. 5 rules ke flags ----------
RULE_FLAGS = ["passes_q_a", "passes_q_b", "passes_q_c", "passes_q_d", "passes_q_e"]

@dlt.table(name=f"{CATALOG}.silver.claims_checked",
           comment="Latest version per claim with one pass/fail flag per rule")
@dlt.expect_all({f: f for f in RULE_FLAGS})                       # warn-only, Data Quality tab me dikhega
def claims_checked():
    members   = (spark.read.table(MEMBERS_TBL).select("member_id").distinct()
                 .withColumn("_member_found", lit(True)))
    hospitals = (spark.read.table(HOSPITALS_TBL).select("hospital_id").distinct()
                 .withColumn("_hospital_found", lit(True)))

    df = (spark.read.table(f"{CATALOG}.silver.claims_latest")
          .join(broadcast(members),   "member_id",   "left")
          .join(broadcast(hospitals), "hospital_id", "left"))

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
        # Q-A referential integrity: member aur hospital dono exist karte hon
        .withColumn("passes_q_a", ok(col("_member_found").isNotNull() & col("_hospital_found").isNotNull()))
        # Q-B date ordering
        .withColumn("passes_q_b", ok(
              col("admission_date").isNotNull() & col("discharge_date").isNotNull()
            & (col("discharge_date") >= col("admission_date"))
            & (col("admission_date") <= lit(FROZEN_DATE).cast("date"))
            & (col("settled_ts").isNull() | (col("settled_ts") >= col("submitted_ts")))))
        # Q-C amount sanity
        .withColumn("passes_q_c", ok(
              (col("billed_amount") > 0) & (col("room_rent_per_day") >= 0)
            & (col("approved_amount").isNull() |
               ((col("approved_amount") >= 0) & (col("approved_amount") <= col("billed_amount"))))))
        # Q-D status consistency
        .withColumn("passes_q_d", ok(status_ok))
        # Q-E room math: room_days = discharge - admission
        # (edge case: same-day admission/discharge with room_days = 1 is valid, not quarantined)
        .withColumn("passes_q_e", ok(
              (col("room_days") == datediff(col("discharge_date"), col("admission_date")))
            | ((col("admission_date") == col("discharge_date")) & (col("room_days") == 1))))
        .drop("_member_found", "_hospital_found"))


# ---------- 4. clean / quarantine ----------
ALL_PASS = " AND ".join(RULE_FLAGS)

@dlt.table(name=f"{CATALOG}.silver.claims", comment="Claims that pass all 5 rules")
def claims_clean():
    return (spark.read.table(f"{CATALOG}.silver.claims_checked")
            .filter(ALL_PASS).select(*CLAIM_COLS))

@dlt.table(name=f"{CATALOG}.silver.claims_quarantine",
           comment="Claims failing at least one rule. Nothing is dropped")
def claims_quarantine():
    failed = array_compact(array(
        when(~col("passes_q_a"), lit("Q-A")),
        when(~col("passes_q_b"), lit("Q-B")),
        when(~col("passes_q_c"), lit("Q-C")),
        when(~col("passes_q_d"), lit("Q-D")),
        when(~col("passes_q_e"), lit("Q-E"))))
    return (spark.read.table(f"{CATALOG}.silver.claims_checked")
            .filter(f"NOT ({ALL_PASS})")
            .withColumn("failed_rules", failed)
            .select(*CLAIM_COLS, "failed_rules"))