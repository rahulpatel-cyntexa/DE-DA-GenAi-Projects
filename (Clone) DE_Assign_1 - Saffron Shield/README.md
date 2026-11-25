# Saffron Shield: Claims Lakehouse

A Databricks lakehouse (bronze → silver → gold) for a health insurer's claims.
Every claim is enriched with the **plan and network facts that were true on its admission date**, not today's.
All date logic uses the frozen date **2026-06-30**. No payout or eligibility logic is included.

## Run order
1. `notebooks/01_r1_setup.sql` creates the catalog, schemas and volume.
2. Upload `plans.csv` and `hospitals.csv` through the UI (Create table).
3. Run `claims_pipeline` (bronze + silver).
4. Run `notebooks/05_gold.sql` (gold Delta tables).
5. Run the Designer flow to build `hospital_monthly_designer`.
6. Run `notebooks/99_final_checks.sql`, then `grader/00_grader`.

## Rebuild and verify

| Step | What to do | Verify |
|---|---|---|
| R1 Setup | Catalog `claims`, schemas `raw/bronze/silver/gold`, volume `raw.landing`. Load plans and hospitals via UI, members and network history via pipeline. | Row counts in `claims.raw`: plans 4, hospitals 40, members 500, network history 41 |
| R2 Bronze | Auto Loader reads files from the volume. Schema evolution is on, and `_source_file` and `_ingest_ts` are added. | Re-running adds no rows. `channel` appears after batch 005 |
| R3 Silver claims | Keep the latest version per `claim_id`, then check rules Q-A to Q-E. Failing rows go to quarantine with `failed_rules`. | `clean + quarantine = distinct claim_ids` |
| R4 Policy history | SCD2 table built from the change feed, ordered by event time (`op_ts`). | Each member has at most one row with empty `__END_AT` |
| R5 Gold | `05_gold.sql` builds `claims_enriched` (31 columns) and `hospital_monthly`. | Gold count = `claims_clean` count. No NULL plan or network flag |
| R6 Designer | Same monthly summary rebuilt visually. | `EXCEPT ALL` in both directions returns 0 rows |
| R7 Delta | Gold is a Delta table clustered by `admission_month, hospital_id`. | `DESCRIBE HISTORY`, `VERSION AS OF`, `DESCRIBE DETAIL` all work |

## Rules used
- **Plan at admission:** a policy version applies from its start date up to, but **not including**, the next version's start.
- **Network:** in-network if `network_from <= admission_date <= network_to`. **Both ends are inclusive**, and a blank end means still in-network.
- **Tenure:** whole months from the member's **first-ever** policy start to admission.
- **Turnaround:** whole days from submitted to settled. NULL until the claim is settled.
- **Quarantine rules:** Q-A referential integrity, Q-B date ordering, Q-C amount sanity, Q-D status consistency, Q-E room math.

## Design decisions
- **Dedupe before quarantine.** A resubmitted claim is judged on its latest version only. Otherwise an old bad draft would be quarantined wrongly.
- **SCD Type 1** on claims (latest version wins). **SCD Type 2** on policy history (we need the plan as of any date).
- **Out-of-order change events** are handled by sequencing on `op_ts`, not file arrival order.
- **Reference tables** (plans, hospitals, members) are validated, and bad rows go to `<table>_quarantine`. The network history already holds intervals, so it gets no SCD.
- **Gold is built in a notebook, not in the pipeline.** Pipeline materialized views don't support `DESCRIBE HISTORY` or time travel, which R7 needs. A `MERGE` updates only changed rows.
- **DELETE events:** `<your decision, e.g. a delete closes the member's current version>`
- **`policy_start_date`:** `<first-ever start / start of the version valid at admission>`

## Known assumptions and limitations
- Q-A to Q-E definitions are my reading of the brief, to be confirmed with the grader.
- Turnaround and tenure edge cases (`datediff` vs elapsed 24-hour periods, `months_between`) are to be confirmed with the grader.
- `<anything that was a workaround or didn't work>`
- Grader result: see `evidence/scorecard.json` once the grader has been run.

## Evidence
`evidence/scorecard.json` and `evidence/screenshots/`: `r1_ui_upload.png`, `r3_pipeline_graph.png`, `r3_data_quality.png`, `r6_designer.png`, `r7_history.png`.