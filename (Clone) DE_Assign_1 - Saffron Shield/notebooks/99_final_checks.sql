-- ============================================================
-- SECTION 0: ONE-SHOT SUMMARY 
-- ============================================================
WITH c AS (
  -- R1
  SELECT 'R1 plans rows = 4'            AS chk, (SELECT COUNT(*) FROM claims.bronze.plans)                    AS actual, 4   AS expected UNION ALL
  SELECT 'R1 hospitals rows = 40',              (SELECT COUNT(*) FROM claims.bronze.hospitals),                       40  UNION ALL
  SELECT 'R1 members rows = 500',               (SELECT COUNT(*) FROM claims.bronze.members),                         500 UNION ALL
  SELECT 'R1 network history rows = 41',        (SELECT COUNT(*) FROM claims.bronze.hospital_network_history),        41  UNION ALL
  -- R2
  SELECT 'R2 bronze.claims has _source_file/_ingest_ts/channel (3)',
         (SELECT COUNT(*) FROM claims.information_schema.columns
          WHERE table_schema='bronze' AND table_name='claims'
            AND column_name IN ('_source_file','_ingest_ts','channel')), 3 UNION ALL
  SELECT 'R2 bronze rows with NULL lineage',
         (SELECT COUNT(*) FROM claims.bronze.claims WHERE _source_file IS NULL OR _ingest_ts IS NULL), 0 UNION ALL
  -- R3
  SELECT 'R3 clean + quarantine - distinct claims',
         (SELECT COUNT(*) FROM claims.silver.claims) + (SELECT COUNT(*) FROM claims.silver.claims_quarantine)
         - (SELECT COUNT(DISTINCT claim_id) FROM claims.bronze.claims), 0 UNION ALL
  SELECT 'R3 claims in both clean and quarantine',
         (SELECT COUNT(*) FROM claims.silver.claims c JOIN claims.silver.claims_quarantine q USING (claim_id)), 0 UNION ALL
  SELECT 'R3 duplicate claim_id in clean',
         (SELECT COUNT(*) FROM (SELECT claim_id FROM claims.silver.claims GROUP BY 1 HAVING COUNT(*)>1)), 0 UNION ALL
  SELECT 'R3 quarantine rows with empty failed_rules',
         (SELECT COUNT(*) FROM claims.silver.claims_quarantine WHERE size(failed_rules)=0), 0 UNION ALL
  SELECT 'R3 distinct rule labels in quarantine = 5',
         (SELECT COUNT(DISTINCT r) FROM claims.silver.claims_quarantine LATERAL VIEW explode(failed_rules) t AS r), 5 UNION ALL
  -- R4
  SELECT 'R4 members with >1 current version',
         (SELECT COUNT(*) FROM (SELECT member_id FROM claims.silver.policy_change WHERE __END_AT IS NULL GROUP BY 1 HAVING COUNT(*)>1)), 0 UNION ALL
  SELECT 'R4 policy_change quarantine rows',
         (SELECT COUNT(*) FROM claims.silver.policy_changes_quarantine), 0 UNION ALL
  SELECT 'R4 plan_codes in SCD2 missing from bronze.plans',
         (SELECT COUNT(*) FROM (SELECT plan_code FROM claims.silver.policy_change EXCEPT SELECT plan_code FROM claims.bronze.plans)), 0 UNION ALL
  -- R5
  SELECT 'R5 gold rows - clean rows',
         (SELECT COUNT(*) FROM claims.gold.claims_enriched) - (SELECT COUNT(*) FROM claims.silver.claims), 0 UNION ALL
  SELECT 'R5 gold column count = 31',
         (SELECT COUNT(*) FROM claims.information_schema.columns WHERE table_schema='gold' AND table_name='claims_enriched'), 31 UNION ALL
  SELECT 'R5 forbidden columns present',
         (SELECT COUNT(*) FROM claims.information_schema.columns
          WHERE table_schema='gold' AND table_name='claims_enriched'
            AND column_name IN ('payable','is_payable','payable_amount','eligible','is_eligible',
                                'waiting_period_ok','copay_pct','ped_waiting_months','initial_waiting_days')), 0 UNION ALL
  SELECT 'R5 NULL plan_code_at_admission',
         (SELECT COUNT(*) FROM claims.gold.claims_enriched WHERE plan_code_at_admission IS NULL), 0 UNION ALL
  SELECT 'R5 NULL is_network_at_admission',
         (SELECT COUNT(*) FROM claims.gold.claims_enriched WHERE is_network_at_admission IS NULL), 0 UNION ALL
  SELECT 'R5 NULL policy_tenure_months',
         (SELECT COUNT(*) FROM claims.gold.claims_enriched WHERE policy_tenure_months IS NULL), 0 UNION ALL
  SELECT 'R5 turnaround set but not settled',
         (SELECT COUNT(*) FROM claims.gold.claims_enriched WHERE turnaround_days IS NOT NULL AND settled_ts IS NULL), 0 UNION ALL
  SELECT 'R5 hospital_monthly NULL total_approved',
         (SELECT COUNT(*) FROM claims.gold.hospital_monthly WHERE total_approved IS NULL), 0 UNION ALL
  SELECT 'R5 hospital_monthly claim_count - gold rows',
         (SELECT COALESCE(SUM(claim_count),0) FROM claims.gold.hospital_monthly) - (SELECT COUNT(*) FROM claims.gold.claims_enriched), 0 UNION ALL
  -- R6
  SELECT 'R6 monthly EXCEPT ALL designer',
         (SELECT COUNT(*) FROM (SELECT * FROM claims.gold.hospital_monthly EXCEPT ALL SELECT * FROM claims.gold.hospital_monthly_designer)), 0 UNION ALL
  SELECT 'R6 designer EXCEPT ALL monthly',
         (SELECT COUNT(*) FROM (SELECT * FROM claims.gold.hospital_monthly_designer EXCEPT ALL SELECT * FROM claims.gold.hospital_monthly)), 0
)
SELECT chk, actual, expected, IF(actual = expected, 'PASS', 'FAIL') AS status
FROM c
ORDER BY status DESC, chk;

-- ============================================================
-- SECTION 1: R1 NAMESPACE + REFERENCE TABLES
-- ============================================================
SHOW SCHEMAS IN claims;            -- expect raw, bronze, silver, gold
-- COMMAND ----------
SHOW VOLUMES IN claims.raw;        -- expect landing
-- COMMAND ----------
SHOW TABLES IN claims.bronze;         -- plans, hospitals, members, hospital_network_history
-- COMMAND ----------
-- column names/types vs contract
SELECT table_name, ordinal_position, column_name, data_type
FROM claims.information_schema.columns
WHERE table_schema = 'bronze'
  AND table_name IN ('plans','hospitals','members','hospital_network_history')
ORDER BY table_name, ordinal_position;
-- expect network_from / network_to = DATE
-- COMMAND ----------
-- keys must be unique (all three queries should return 0 rows)
SELECT 'plans'   t, plan_code   k, COUNT(*) n FROM claims.bronze.plans     GROUP BY plan_code   HAVING COUNT(*) > 1
UNION ALL
SELECT 'hospitals',  hospital_id,   COUNT(*)   FROM claims.bronze.hospitals GROUP BY hospital_id HAVING COUNT(*) > 1
UNION ALL
SELECT 'members',    member_id,     COUNT(*)   FROM claims.bronze.members   GROUP BY member_id   HAVING COUNT(*) > 1;
-- COMMAND ----------
-- overlapping network intervals for the same hospital (expect 0 rows)
SELECT a.hospital_id, a.network_from, a.network_to, b.network_from AS next_from
FROM claims.bronze.hospital_network_history a
JOIN claims.bronze.hospital_network_history b
  ON a.hospital_id = b.hospital_id AND a.network_from < b.network_from
 AND (a.network_to IS NULL OR a.network_to >= b.network_from);

-- COMMAND ----------

-- ============================================================
-- SECTION 2: R2 BRONZE
-- ============================================================
DESCRIBE claims.bronze.claims;      -- must show channel, _source_file, _ingest_ts
-- COMMAND ----------
-- raw rows per batch file. channel should be NULL for batches 001-004, filled from 005.
SELECT _source_file, COUNT(*) AS rows, COUNT(channel) AS rows_with_channel
FROM claims.bronze.claims
GROUP BY _source_file
ORDER BY _source_file;
-- COMMAND ----------
-- bronze keeps resubmissions: total rows >= distinct claims
SELECT COUNT(*) AS total_rows, COUNT(DISTINCT claim_id) AS distinct_claims
FROM claims.bronze.claims;
-- COMMAND ----------
-- IDEMPOTENCY: note this number, re-run claims_pipeline, run again. It must not change.
SELECT COUNT(*) AS bronze_claims_rows FROM claims.bronze.claims;
-- COMMAND ----------
SELECT op, COUNT(*) AS events FROM claims.bronze.policy_change GROUP BY op;

-- COMMAND ----------

-- ============================================================
-- SECTION 3: R3 QUARANTINE
-- ============================================================
-- 3.1 nothing vanished: both numbers must match
SELECT (SELECT COUNT(*) FROM claims.silver.claims)
     + (SELECT COUNT(*) FROM claims.silver.claims_quarantine) AS clean_plus_quarantine,
       (SELECT COUNT(DISTINCT claim_id) FROM claims.bronze.claims) AS distinct_claims;
-- COMMAND ----------
-- 3.2 how many claims fail each rule (each of Q-A..Q-E should show a block)
SELECT r AS rule, COUNT(*) AS claims
FROM claims.silver.claims_quarantine
LATERAL VIEW explode(failed_rules) t AS r
GROUP BY r ORDER BY r;
-- COMMAND ----------
-- 3.3 claims that fail more than one rule
SELECT size(failed_rules) AS rules_failed, COUNT(*) AS claims
FROM claims.silver.claims_quarantine GROUP BY 1 ORDER BY 1;
-- COMMAND ----------
-- 3.4 latest version wins: clean/quarantine rows whose submitted_ts is NOT the max in bronze (expect 0)
WITH latest AS (
  SELECT claim_id, MAX(to_timestamp(submitted_ts)) AS max_ts FROM claims.bronze.claims GROUP BY claim_id
), kept AS (
  SELECT claim_id, submitted_ts FROM claims.silver.claims
  UNION ALL
  SELECT claim_id, submitted_ts FROM claims.silver.claims_quarantine
)
SELECT COUNT(*) AS not_latest_version
FROM kept k JOIN latest l USING (claim_id)
WHERE k.submitted_ts <> l.max_ts;
-- COMMAND ----------
-- 3.5 failed_rules type must be ARRAY<STRING>
SELECT column_name, data_type
FROM claims.information_schema.columns
WHERE table_schema='silver' AND table_name='claims_quarantine' AND column_name='failed_rules';
-- COMMAND ----------
-- 3.6 quarantine columns = clean columns + failed_rules (extra/missing should both be empty)
WITH c AS (SELECT column_name FROM claims.information_schema.columns WHERE table_schema='silver' AND table_name='claims'),
     q AS (SELECT column_name FROM claims.information_schema.columns WHERE table_schema='silver' AND table_name='claims_quarantine')
SELECT 'in clean, not in quarantine' AS side, column_name FROM (SELECT column_name FROM c EXCEPT SELECT column_name FROM q)
UNION ALL
SELECT 'in quarantine, not in clean', column_name FROM (SELECT column_name FROM q EXCEPT SELECT column_name FROM c)
ORDER BY side, column_name;
-- expected: only failed_rules under "in quarantine, not in clean"
-- COMMAND ----------
-- 3.7 the five warn-only flags (Data Quality tab screenshot comes from claims_checked)
SELECT SUM(CAST(NOT passes_q_a AS INT)) AS fail_a, SUM(CAST(NOT passes_q_b AS INT)) AS fail_b,
       SUM(CAST(NOT passes_q_c AS INT)) AS fail_c, SUM(CAST(NOT passes_q_d AS INT)) AS fail_d,
       SUM(CAST(NOT passes_q_e AS INT)) AS fail_e
FROM claims.silver.claims_checked;
-- COMMAND ----------
-- 3.8 reference quarantine tables (expect all 0 unless the data really has bad rows)
SELECT 'plans' t, COUNT(*) n FROM claims.silver.plans_quarantine
UNION ALL SELECT 'hospitals', COUNT(*) FROM claims.silver.hospitals_quarantine
UNION ALL SELECT 'members', COUNT(*) FROM claims.silver.members_quarantine
UNION ALL SELECT 'network', COUNT(*) FROM claims.silver.hospital_network_history_quarantine;

-- COMMAND ----------

-- ============================================================
-- SECTION 4: R4 SCD2 POLICY HISTORY
-- ============================================================
DESCRIBE claims.silver.policy_change;   -- member_id, policy_id, plan_code, effective_from, __START_AT, __END_AT
-- COMMAND ----------
SELECT COUNT(*) AS scd2_rows, COUNT(DISTINCT member_id) AS members,
       SUM(CASE WHEN __END_AT IS NULL THEN 1 ELSE 0 END) AS current_rows
FROM claims.silver.policy_change;
-- COMMAND ----------
-- two versions of one member with the same effective_from (expect 0 rows)
SELECT member_id, effective_from, COUNT(*) AS n
FROM claims.silver.policy_change
GROUP BY 1, 2 HAVING COUNT(*) > 1;
-- COMMAND ----------
-- WRONG CURRENT PLAN check: the current row should have the latest effective_from (expect 0 rows)
WITH d AS (
  SELECT member_id, effective_from, __END_AT,
         MAX(effective_from) OVER (PARTITION BY member_id) AS max_eff
  FROM claims.silver.policy_change
)
SELECT member_id, effective_from AS current_eff, max_eff
FROM d WHERE __END_AT IS NULL AND effective_from < max_eff;
-- COMMAND ----------
-- members that had out-of-order events in the feed (op_ts order differs from effective_from order)
WITH e AS (
  SELECT member_id, to_date(effective_from) AS eff, to_timestamp(op_ts) AS ts,
         LAG(to_date(effective_from)) OVER (PARTITION BY member_id ORDER BY to_timestamp(op_ts)) AS prev_eff
  FROM claims.bronze.policy_change WHERE op <> 'DELETE'
)
SELECT DISTINCT member_id FROM e WHERE eff < prev_eff;
-- pick one member_id from above and look at their history:
-- SELECT * FROM claims.silver.policy_change WHERE member_id = '<member_id>' ORDER BY effective_from;
-- COMMAND ----------
-- members in the 500 who have NO policy history at all (their claims would get a NULL plan)
SELECT m.member_id
FROM claims.bronze.members m
LEFT ANTI JOIN claims.silver.policy_change d ON d.member_id = m.member_id;

-- COMMAND ----------

-- ============================================================
-- SECTION 5: R5 GOLD (claims_enriched + hospital_monthly)
-- ============================================================
-- 5.1 exact column list: both columns should be empty arrays
WITH expected AS (
  SELECT array('claim_id','member_id','policy_id','hospital_id','admission_date','discharge_date','admission_month',
    'diagnosis_code','procedure_code','is_pre_existing','claim_type','billed_amount','room_rent_per_day','room_days',
    'status','approved_amount','rejection_code','submitted_ts','settled_ts','channel','plan_code_at_admission',
    'plan_family','room_rent_cap_per_day','policy_start_date','policy_tenure_months','length_of_stay',
    'room_rent_over_cap','turnaround_days','is_network_at_admission','hospital_city','hospital_city_tier') AS cols
), actual AS (
  SELECT collect_list(column_name) AS cols
  FROM claims.information_schema.columns WHERE table_schema='gold' AND table_name='claims_enriched'
)
SELECT array_except(e.cols, a.cols) AS missing_columns, array_except(a.cols, e.cols) AS extra_columns
FROM expected e CROSS JOIN actual a;
-- COMMAND ----------
-- 5.2 required types
SELECT column_name, data_type
FROM claims.information_schema.columns
WHERE table_schema='gold' AND table_name='claims_enriched'
  AND column_name IN ('admission_month','policy_start_date','plan_code_at_admission','policy_tenure_months',
                      'length_of_stay','turnaround_days','room_rent_over_cap','is_network_at_admission')
ORDER BY column_name;
-- expected: DATE, DATE, STRING, INT, INT, INT, BOOLEAN, BOOLEAN
-- COMMAND ----------
-- 5.3 no duplicate claims in gold (expect 0 rows)
SELECT claim_id, COUNT(*) FROM claims.gold.claims_enriched GROUP BY 1 HAVING COUNT(*) > 1;
-- COMMAND ----------
-- 5.4 nulls where facts must exist (all 0)
SELECT SUM(CASE WHEN plan_family IS NULL THEN 1 ELSE 0 END)           AS null_plan_family,
       SUM(CASE WHEN room_rent_cap_per_day IS NULL THEN 1 ELSE 0 END) AS null_rent_cap,
       SUM(CASE WHEN room_rent_over_cap IS NULL THEN 1 ELSE 0 END)    AS null_over_cap,
       SUM(CASE WHEN policy_start_date IS NULL THEN 1 ELSE 0 END)     AS null_policy_start,
       SUM(CASE WHEN length_of_stay IS NULL THEN 1 ELSE 0 END)        AS null_los,
       SUM(CASE WHEN hospital_city IS NULL THEN 1 ELSE 0 END)         AS null_city,
       SUM(CASE WHEN admission_month IS NULL THEN 1 ELSE 0 END)       AS null_month
FROM claims.gold.claims_enriched;
-- COMMAND ----------
-- 5.5 settled claims must have turnaround; unsettled must not
SELECT (settled_ts IS NOT NULL) AS is_settled, (turnaround_days IS NOT NULL) AS has_turnaround, COUNT(*) AS claims
FROM claims.gold.claims_enriched GROUP BY 1, 2 ORDER BY 1, 2;
-- COMMAND ----------
-- 5.6 INDEPENDENT RECHECK of plan at admission: latest version with effective_from <= admission_date (expect 0)
WITH ranked AS (
  SELECT c.claim_id, p.plan_code,
         ROW_NUMBER() OVER (PARTITION BY c.claim_id ORDER BY p.effective_from DESC) AS rn
  FROM claims.silver.claims c
  LEFT JOIN claims.silver.policy_change p
    ON p.member_id = c.member_id AND p.effective_from <= c.admission_date
)
SELECT COUNT(*) AS wrong_plan
FROM ranked r JOIN claims.gold.claims_enriched g USING (claim_id)
WHERE r.rn = 1 AND NOT (r.plan_code <=> g.plan_code_at_admission);
-- COMMAND ----------
-- 5.7 BOUNDARY (policy, end exclusive): admission ON a version's start date must get THAT version (expect 0)
SELECT COUNT(*) AS wrong_on_boundary_day
FROM claims.gold.claims_enriched g
JOIN claims.silver.policy_change p ON p.member_id = g.member_id AND p.effective_from = g.admission_date
WHERE g.plan_code_at_admission <> p.plan_code;
-- COMMAND ----------
-- 5.8 BOUNDARY (policy): sample of claims admitted the day BEFORE a version start; they must show the OLD plan
SELECT g.claim_id, g.member_id, g.admission_date, g.plan_code_at_admission AS plan_in_gold,
       p.plan_code AS plan_starting_next_day, p.effective_from AS next_version_start
FROM claims.gold.claims_enriched g
JOIN claims.silver.policy_change p ON p.member_id = g.member_id AND p.effective_from = date_add(g.admission_date, 1)
LIMIT 20;
-- COMMAND ----------
-- 5.9 BOUNDARY (network, both ends inclusive): admission on network_from or network_to must be TRUE (expect 0)
SELECT COUNT(*) AS boundary_marked_out_of_network
FROM claims.gold.claims_enriched g
JOIN claims.bronze.hospital_network_history n
  ON n.hospital_id = g.hospital_id AND (g.admission_date = n.network_from OR g.admission_date = n.network_to)
WHERE g.is_network_at_admission = false;
-- COMMAND ----------