from datetime import date, datetime
from decimal import Decimal
from pyspark.sql.types import *
from quarantine_rules import add_rule_flags, failed_rules_expr, dedupe_latest

SCHEMA = StructType([
    StructField("claim_id", StringType()),
    StructField("admission_date", DateType()),
    StructField("discharge_date", DateType()),
    StructField("billed_amount", DecimalType(12, 2)),
    StructField("room_rent_per_day", DecimalType(12, 2)),
    StructField("room_days", IntegerType()),
    StructField("status", StringType()),
    StructField("approved_amount", DecimalType(12, 2)),
    StructField("rejection_code", StringType()),
    StructField("submitted_ts", TimestampType()),
    StructField("settled_ts", TimestampType()),
    StructField("_ingest_ts", TimestampType()),
    StructField("_member_found", BooleanType()),
    StructField("_hospital_found", BooleanType()),
])

BASE = dict(
    claim_id="C1",
    admission_date=date(2026, 1, 10), discharge_date=date(2026, 1, 13),
    billed_amount=Decimal("50000.00"), room_rent_per_day=Decimal("3000.00"),
    room_days=3, status="submitted",
    approved_amount=None, rejection_code=None,
    submitted_ts=datetime(2026, 1, 14, 10, 0, 0), settled_ts=None,
    _ingest_ts=datetime(2026, 1, 14, 11, 0, 0),
    _member_found=True, _hospital_found=True,
)


def make(spark, rows):
    data = [tuple(r[f.name] for f in SCHEMA.fields) for r in rows]
    return spark.createDataFrame(data, SCHEMA)


def failed(spark, **overrides):
    df = make(spark, [{**BASE, **overrides}])
    df = add_rule_flags(df)
    return df.withColumn("failed_rules", failed_rules_expr()).collect()[0]["failed_rules"]


def test_clean_row(spark):
    assert failed(spark) == []

def test_q_a_member_missing(spark):
    assert failed(spark, _member_found=None) == ["Q-A"]

def test_q_b_admission_after_frozen_date(spark):
    assert failed(spark, admission_date=date(2026, 7, 1),
                  discharge_date=date(2026, 7, 4)) == ["Q-B"]

def test_q_c_billed_amount_zero(spark):
    assert failed(spark, billed_amount=Decimal("0.00")) == ["Q-C"]

def test_q_d_approved_without_amount(spark):
    assert failed(spark, status="approved", approved_amount=None) == ["Q-D"]

def test_q_e_room_days_mismatch(spark):
    assert failed(spark, room_days=5) == ["Q-E"]

def test_dedupe_keeps_latest_submitted_ts(spark):
    old = {**BASE, "submitted_ts": datetime(2026, 1, 1, 9, 0, 0), "billed_amount": Decimal("100.00")}
    new = {**BASE, "submitted_ts": datetime(2026, 1, 2, 9, 0, 0), "billed_amount": Decimal("200.00")}
    out = dedupe_latest(make(spark, [old, new])).collect()
    assert len(out) == 1
    assert out[0]["billed_amount"] == Decimal("200.00")