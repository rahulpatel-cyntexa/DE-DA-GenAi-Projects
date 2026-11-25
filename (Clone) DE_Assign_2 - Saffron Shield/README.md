# Saffron Shield: Claims Lakehouse (Paper 1 + Paper 2)

Databricks Free Edition project for a fictional Indian health insurer.
Paper 1 built the claims lakehouse (bronze, silver, gold). Paper 2 adds governance, orchestration, CLI, a deployable bundle and local tests.

- Catalog: `claims` (schemas `raw`, `bronze`, `silver`, `gold`, `gov`)
- Landing volume: `/Volumes/claims/raw/landing/`
- Compute: serverless only (Free Edition)
- Frozen as-of date: 2026-06-30

## Repo layout

<<FILL: adjust to the real tree>>

```
databricks.yml              # bundle definition (R6)
pipeline/                   # bronze.py, silver_reference.py, silver_claims.py
notebooks/                  # 05_gold, governance and audit notebooks
src/quarantine_rules.py     # Q-A..Q-E rules module (R7)
tests/                      # conftest.py, test_rules.py (R7)
jobs/claims_daily.json      # job definition (R4)
evidence/                   # logs, screenshots, lineage answer
```

## Prerequisites

| Tool | Version | Used for |
|---|---|---|
| Databricks workspace | Free Edition | everything |
| Databricks CLI | 0.2xx or newer (`databricks -v`) | R5, R6 |
| Python | 3.11 to 3.13 | R7 |
| Java | 17 or 21 (20 also ran here) | R7 (local Spark) |
| Git | any | clone and commit |

Shell used in this README: **PowerShell** on Windows.

---

## CLI setup

**Requirement (R5):** use the CLI without the browser, authenticated with a personal access token (PAT) under a named profile. The token must never be committed.

### How to run

1. Install the CLI.
   ```powershell
   winget install Databricks.DatabricksCLI
   databricks -v
   ```
2. Create a PAT in the workspace: profile icon, Settings, Developer, Access tokens, Generate new token. Comment `saffron-cli`, lifetime 7 days. Copy it once.
3. Create the profile. Paste the token when asked (nothing is echoed).
   ```powershell
   databricks configure --profile saffron --host https://dbc-5900cfd5-17f5.cloud.databricks.com
   ```
   The token is stored in `~/.databrickscfg`, which is outside the repo.
4. Run the end-to-end check from the repo root and keep the output.
   ```powershell
   mkdir evidence\cli
   $L = "evidence\cli\r5_cli_log.txt"
   "== catalogs ==" | Tee-Object -FilePath $L
   databricks catalogs list -p saffron 2>&1 | Tee-Object -Append -FilePath $L
   "== file copy ==" | Tee-Object -Append -FilePath $L
   "cli test" | Out-File -Encoding ascii cli_test.txt
   databricks fs mkdir dbfs:/Volumes/claims/raw/landing/cli_check -p saffron
   databricks fs cp .\cli_test.txt dbfs:/Volumes/claims/raw/landing/cli_check/cli_test.txt -p saffron 2>&1 | Tee-Object -Append -FilePath $L
   "== job list ==" | Tee-Object -Append -FilePath $L
   databricks jobs list -p saffron 2>&1 | Tee-Object -Append -FilePath $L
   "== run start ==" | Tee-Object -Append -FilePath $L
   databricks jobs run-now <JOB_ID> --no-wait -p saffron 2>&1 | Tee-Object -Append -FilePath $L
   "== run result ==" | Tee-Object -Append -FilePath $L
   databricks jobs get-run <RUN_ID> -p saffron 2>&1 | Tee-Object -Append -FilePath $L
   ```
   `<JOB_ID>` is the `claims_daily` row in `jobs list`. `<RUN_ID>` is in the `run-now` output. If `run-now <JOB_ID>` is rejected, use `--job-id <JOB_ID>`. Repeat `get-run` until the run finishes.

### How to confirm

- `databricks auth describe -p saffron` shows auth type **pat**.
- `evidence/cli/r5_cli_log.txt` contains the catalog listing, the file copy, the run start, and `"result_state": "SUCCESS"`.
- The copy goes to `cli_check/`, never to `claims_raw/` (that folder fires the job trigger).
- No secret in the repo: `git grep -i "dapi"` returns nothing, and `.gitignore` contains `.databrickscfg` and `*.token`.

---

## Bundle deploy

**Requirement (R6):** the whole pipeline is one deployable package with two targets. `dev` writes to `claims_dev`, `prod` writes to `claims_prod`. Both read raw data from `claims`, so raw data is not duplicated. Only the target catalog differs.

### Design

- Variables: `source_catalog` (default `claims`) and `target_catalog` (`claims_dev` for dev, `claims_prod` for prod).
- Pipeline `claims_bundle_pipeline_<target>` on serverless. Job `claims_bundle_job_<target>` runs the pipeline, then the gold notebook.
- Names differ on purpose from `claims_pipeline` and `claims_daily`, so the bundle never touches the main catalog's objects.
- Pipeline code reads `catalog` and `source_catalog` from pipeline configuration (default `claims`, so the main pipeline is unchanged). The gold notebook takes `target_catalog` as a parameter.

### How to run

1. One-time: create the target catalogs and schemas in the SQL editor.
   ```sql
   CREATE CATALOG IF NOT EXISTS claims_dev;
   CREATE CATALOG IF NOT EXISTS claims_prod;
   CREATE SCHEMA IF NOT EXISTS claims_dev.bronze;  CREATE SCHEMA IF NOT EXISTS claims_dev.silver;  CREATE SCHEMA IF NOT EXISTS claims_dev.gold;
   CREATE SCHEMA IF NOT EXISTS claims_prod.bronze; CREATE SCHEMA IF NOT EXISTS claims_prod.silver; CREATE SCHEMA IF NOT EXISTS claims_prod.gold;
   ```
2. From the repo root, in this order (Free Edition runs one pipeline at a time, so dev finishes before prod):
   ```powershell
   $L = "evidence\cli\r6_bundle_log.txt"
   databricks bundle validate -t dev -p saffron 2>&1 | Tee-Object -FilePath $L
   databricks bundle deploy   -t dev -p saffron 2>&1 | Tee-Object -Append -FilePath $L
   databricks bundle run bundle_job -t dev -p saffron 2>&1 | Tee-Object -Append -FilePath $L
   databricks bundle deploy   -t prod -p saffron 2>&1 | Tee-Object -Append -FilePath $L
   databricks bundle run bundle_job -t prod -p saffron 2>&1 | Tee-Object -Append -FilePath $L
   ```

### How to confirm

```sql
SELECT 'main' s, count(*) n FROM claims.gold.claims_enriched
UNION ALL SELECT 'dev',  count(*) FROM claims_dev.gold.claims_enriched
UNION ALL SELECT 'prod', count(*) FROM claims_prod.gold.claims_enriched;
```

- Counts (and a sum of one amount column) match across main, dev and prod. Result: <<FILL: numbers>>
- `claims_dev.gold.hospital_monthly` and `claims_prod.gold.hospital_monthly` have the same columns as `claims.gold.hospital_monthly` (`DESCRIBE TABLE`).
- `evidence/cli/r6_bundle_log.txt` shows validate, then dev deploy and run, then prod deploy and run.
- Counts only match once `batch_007` is already ingested in the main catalog, because dev and prod read all batches from a fresh checkpoint.

---

## Run the tests locally

**Requirement (R7):** the quarantine rules live in `src/quarantine_rules.py` (no `dlt` import), are imported by `pipeline/silver_claims.py`, and are tested on a laptop with local PySpark, no cluster.

### How to run

```powershell
cd <repo-root>
pip install pytest "pyspark>=3.5"
pytest -v 2>&1 | Out-File -Encoding utf8 evidence\r7_pytest_log.txt
Get-Content evidence\r7_pytest_log.txt
```

Tests (`tests/test_rules.py`): one clean row, one failing row per rule Q-A to Q-E (each fails only its own rule), and one dedupe-by-submission-time case.

### Windows note

Spark starts a Python worker by running `python`. On Windows that name can resolve to the Microsoft Store shortcut and the tests fail with "Python worker failed to connect back". `tests/conftest.py` therefore sets `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` to `sys.executable`. If it still fails, switch off the `python.exe` and `python3.exe` entries under Settings, Apps, Advanced app settings, App execution aliases.

### How to confirm

- Line 1 area of `evidence/r7_pytest_log.txt` says `Backend: local PySpark <version> (master=local[1]), no Databricks cluster`.
- The summary says `7 passed` with no failed or errored tests.
- After moving the rules out of the pipeline, `claims.silver.claims` and `claims.silver.claims_quarantine` counts are unchanged (normal update, never full refresh). Before and after: <<FILL: numbers>>

---

## Governance and operations (Paper 2)

### R1: Access control

**What:** adjusters see only claims from hospitals in their mapped states. Only admins see full `national_id` and `phone`. Everyone else sees `****` plus the last 4 characters.

| Object | Purpose |
|---|---|
| `claims.gov.admin_users(user_name)` | who counts as administrator |
| `claims.gov.user_states(user_name, state)` | adjuster to state mapping (Karnataka, Telangana) |
| `claims.gov.mask_last4(v)` | column mask on `claims.raw.members.national_id` and `.phone` |
| `claims.gov.claims_state_filter(p_hospital_id)` | row filter on `claims.gold.claims_enriched.hospital_id` |
| `claims.gov.grants_snapshot` | who can read what, across the catalog |
| `claims.gov.proof_members_admin`, `proof_members_masked` | admin and non-admin view of members |
| `claims.gov.proof_claims_admin`, `proof_claims_mapped`, `proof_claims_unmapped` | admin, mapped user, unmapped user view of claims |

Grants to `account users`: use on catalog `claims`; use plus select on schema `claims.gold`; use on schema `claims.raw`; select on `claims.raw.plans` and `claims.raw.hospitals` only.

**How to run:** run `<<FILL: notebook name, e.g. notebooks/p2_r1_governance.sql>>` top to bottom. Free Edition has one user, so the three personas are produced by changing this user's rows in `admin_users` and `user_states` and snapshotting each result with `CREATE OR REPLACE TABLE ... AS SELECT`. This simulates the personas, it is not real impersonation. The notebook restores the admin and Karnataka/Telangana rows at the end.

**How to confirm:**

```sql
SELECT count(*) FROM claims.gov.proof_claims_admin;      -- all rows
SELECT count(*) FROM claims.gov.proof_claims_mapped;     -- only Karnataka and Telangana hospitals
SELECT count(*) FROM claims.gov.proof_claims_unmapped;   -- 0
SELECT * FROM claims.gov.proof_members_masked LIMIT 5;   -- ****1234 style
SELECT * FROM claims.information_schema.row_filters  WHERE table_name = 'claims_enriched';
SELECT * FROM claims.information_schema.column_masks WHERE table_name = 'members';
SELECT * FROM claims.gov.grants_snapshot;
```

Results: <<FILL: the three counts>>

**Caveats:**
- The mask and filter are only applied on the tables named in the contract. PII also exists in bronze and silver member tables. <<FILL: state if you masked those too, or that they are restricted by grants only>>
- A row filter is attached to `claims.gold.claims_enriched`. If the gold MERGE fails because of it, do not drop the filter to make it pass. Run the gold job as a user listed in `admin_users`.

### R2: Discovery and lineage

**How to run:**
- Tags: `ALTER TABLE claims.raw.members ALTER COLUMN <col> SET TAGS ('pii' = 'true')` for `name`, `dob`, `national_id`, `phone`, `email`.
- Comments: a comment on every `claims.gold` table and every column (`COMMENT ON TABLE`, `ALTER COLUMN ... COMMENT`). <<FILL: notebook name>>
- Lineage: Catalog Explorer, `claims.raw.members`, Lineage tab, column `phone`, then follow each downstream table.

**How to confirm:**
```sql
SELECT column_name, tag_name, tag_value FROM claims.information_schema.column_tags
WHERE schema_name = 'raw' AND table_name = 'members';           -- 5 rows, pii = true

SELECT table_name, column_name FROM claims.information_schema.columns
WHERE table_schema = 'gold' AND (comment IS NULL OR comment = '');   -- 0 rows
```
`evidence/r2_lineage_answer.md` lists the full three-part names of tables that read `claims.raw.members.phone`, one per line, taken from the lineage graph.

### R3: Auditing

**What:** `claims.gov.audit_claims_enriched` holds the last 3 changes to `claims.gold.claims_enriched`: `version BIGINT, changed_at TIMESTAMP, changed_by STRING, operation STRING, source STRING`.

**Source (stated plainly):** `source = 'describe_history'`, from `DESCRIBE HISTORY claims.gold.claims_enriched`. This shows writes and schema changes to this table (who, when, what operation). It does **not** show who read the table, so it is a partial picture. `system.access.audit` would be broader, but it is not used in this workspace. <<FILL: edit if you used it>>

**How to run:** `<<FILL: notebook name>>`, run after R1 and R2 so their changes are in the history.

**How to confirm:** `SELECT * FROM claims.gov.audit_claims_enriched ORDER BY version DESC;` returns exactly 3 rows. The audit table is a snapshot, so rerun the notebook to refresh it.

### R4: Jobs and triggers

**What:** job `claims_daily` with tasks `ingest`, `pipeline`, `dq_check`, `dq_gate`, `publish_gold` (5 tasks).

| Task | What it does |
|---|---|
| `ingest` | checks that files landed in `/Volumes/claims/raw/landing/claims_raw/` |
| `pipeline` | runs `claims_pipeline` as a normal update (never full refresh). Retries: 2 |
| `dq_check` | computes integer `dq_problems` (0 = healthy) and sets it as a task value |
| `dq_gate` | if/else on `dq_problems == 0` |
| `publish_gold` | only on the true branch: MERGE into `claims.gold.claims_enriched`, then governance assertions (row filter attached, no empty gold comments) |

- Trigger: file arrival on `/Volumes/claims/raw/landing/claims_raw/`.
- If the data check fails, `publish_gold` is skipped, so the bad batch stalls quietly and gold stays unchanged.
- The publish step uses MERGE or INSERT only. It never drops or recreates gold tables, so the row filter, masks and comments survive.
- Definition: `jobs/claims_daily.json`.

**How to run:** run the job once manually first (so the checkpoint knows batches 001 to 006), then copy `batch_007.json` into `claims_raw/`. The trigger starts the job.

**How to confirm:**
```sql
SELECT count(*) FROM claims.bronze.claims;      -- before: <<FILL: n>>, after batch_007: n + 120
SELECT claim_id, submitted_ts, count(*) c FROM claims.bronze.claims
GROUP BY claim_id, submitted_ts HAVING count(*) > 1;   -- 0 rows
```
- The run shows `dq_problems = 0` and `publish_gold` ran.
- Bad-batch test: <<FILL: what you broke, that dq_problems > 0, and that publish_gold was skipped>>
- Row filter, masks and comments still present after the run (queries in R1 and R2).

### R8: This runbook

Commit history is one commit per requirement. See the log below.

---

## Paper 1 recap

<<FILL: paste your existing Paper 1 README sections here: layers, validity rules Q-A to Q-E, SCD2 design, gold columns, clustering, R7 history evidence, and your decisions on DELETE events and `policy_start_date`.>>

Rules in one line each (from `src/quarantine_rules.py`):
- Q-A: member and hospital must exist.
- Q-B: admission and discharge dates present, discharge not before admission, admission not after 2026-06-30, settled time not before submitted time.
- Q-C: billed amount > 0, room rent >= 0, approved amount between 0 and billed.
- Q-D: status consistent with approved amount, rejection code and settled time.
- Q-E: room days equal discharge minus admission (same-day with 1 room day is valid).

## Known limitations and assumptions

- R1 personas are simulated by editing this user's mapping rows. Real multi-user impersonation is not possible on Free Edition.
- R3 is a partial audit (writes only), see source note above.
- The grader was not run when this README was written. <<FILL: update once `evidence/scorecard.json` exists>>
- Unconfirmed Paper 1 assumptions: Q-A to Q-E definitions, `policy_start_date` (first-ever start vs version start), turnaround and tenure edge cases, whether gold holds only `claims_clean` rows.

## Commit history

One commit per requirement, in build order:

```
R1 (P2): row filter, PII mask, grants snapshot, persona proofs
R2 (P2): pii tags, gold comments, lineage answer
R3 (P2): gold audit table from DESCRIBE HISTORY
R4 (P2): claims_daily job with DQ gate and file-arrival trigger
R5 (P2): CLI setup and end-to-end log
R7 (P2): quarantine rules module and local pytest
R6 (P2): databricks bundle with dev and prod targets
R8 (P2): README runbook
```

Check with `git log --oneline`.