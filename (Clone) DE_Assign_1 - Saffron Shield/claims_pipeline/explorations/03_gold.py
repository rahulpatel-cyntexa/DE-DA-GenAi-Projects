import dlt
from pyspark.sql.functions import *
from pyspark.sql.window import Window

CATALOG = spark.conf.get("catalog", "claims")

GOLD_COLS = [
    "claim_id","member_id","policy_id","hospital_id","admission_date","discharge_date",
    "admission_month","diagnosis_code","procedure_code","is_pre_existing","claim_type",
    "billed_amount","room_rent_per_day","room_days","status","approved_amount",
    "rejection_code","submitted_ts","settled_ts","channel",
    "plan_code_at_admission","plan_family","room_rent_cap_per_day","policy_start_date",
    "policy_tenure_months","length_of_stay","room_rent_over_cap","turnaround_days",
    "is_network_at_admission","hospital_city","hospital_city_tier"]          # 31

# ---------- policy windows: effective_from se, __START_AT se nahi ----------
@dlt.view(name="policy_versions")
def policy_versions():
    d  = spark.read.table(f"{CATALOG}.silver.policy_change")
    w  = Window.partitionBy("member_id").orderBy("effective_from")
    wm = Window.partitionBy("member_id")
    return (d.select("member_id", "plan_code", "effective_from")
             .withColumn("valid_to_excl", lead("effective_from").over(w))   # next version ki start
             .withColumn("first_start",   min("effective_from").over(wm)))  # pehli policy

# ---------- R5: claims_enriched ----------
@dlt.table(name=f"{CATALOG}.gold.claims_enriched",
           cluster_by=["admission_month", "hospital_id"],                    # R7
           comment="Point-in-time facts per claim. No payout or eligibility logic")
def claims_enriched():
    c  = (spark.read.table(f"{CATALOG}.silver.claims")
          .withColumn("admission_month", trunc("admission_date", "month")))
    pv = dlt.read("policy_versions")

    # 1. admission date pe jo plan version chal raha tha
    joined = (c.alias("c")
        .join(pv.alias("p"),
              (col("c.member_id") == col("p.member_id")) &
              (col("p.effective_from") <= col("c.admission_date")) &
              (col("p.valid_to_excl").isNull() | (col("c.admission_date") < col("p.valid_to_excl"))),
              "left")
        .select("c.*",
                col("p.plan_code").alias("plan_code_at_admission"),
                col("p.first_start").alias("policy_start_date")))

    # 2. plan details
    plans = (spark.read.table(f"{CATALOG}.silver.plans")
             .select(col("plan_code").alias("plan_code_at_admission"),
                     "plan_family", "room_rent_cap_per_day"))
    # 3. hospital details
    hosp = (spark.read.table(f"{CATALOG}.silver.hospitals")
            .select("hospital_id", col("city").alias("hospital_city"),
                    col("city_tier").alias("hospital_city_tier")))
    # 4. network: sirf match hone wali claims, phir flag. Join se claim duplicate nahi hoti
    net = spark.read.table(f"{CATALOG}.silver.hospital_network_history")
    in_net = (c.select("claim_id", "hospital_id", "admission_date")
               .join(net, "hospital_id")
               .filter((col("admission_date") >= col("network_from")) &
                       (col("network_to").isNull() | (col("admission_date") <= col("network_to"))))
               .select("claim_id").distinct()
               .withColumn("_in_net", lit(True)))

    return (joined
        .join(broadcast(plans), "plan_code_at_admission", "left")
        .join(broadcast(hosp),  "hospital_id", "left")
        .join(in_net, "claim_id", "left")
        .withColumn("is_network_at_admission", coalesce(col("_in_net"), lit(False)))
        .withColumn("policy_tenure_months",
                    floor(months_between("admission_date", "policy_start_date")).cast("int"))
        .withColumn("length_of_stay", datediff("discharge_date", "admission_date").cast("int"))
        .withColumn("room_rent_over_cap", col("room_rent_per_day") > col("room_rent_cap_per_day"))
        .withColumn("turnaround_days",
                    when(col("settled_ts").isNotNull(),
                         floor((unix_timestamp("settled_ts") - unix_timestamp("submitted_ts")) / 86400).cast("int")))
        .select(*GOLD_COLS))          # pre_auth_id, _source_file, _ingest_ts yahin hat jate hain

# ---------- R5: hospital_monthly ----------
@dlt.table(name=f"{CATALOG}.gold.hospital_monthly",
           comment="Monthly claim summary per hospital")
def hospital_monthly():
    return (spark.read.table(f"{CATALOG}.gold.claims_enriched")
            .groupBy("hospital_id", "admission_month")
            .agg(count("*").cast("int").alias("claim_count"),
                 sum("billed_amount").cast("decimal(18,2)").alias("total_billed"),
                 coalesce(sum("approved_amount"), lit(0)).cast("decimal(18,2)").alias("total_approved"),
                 sum(when(col("status") == "rejected", 1).otherwise(0)).cast("int").alias("rejected_count")))