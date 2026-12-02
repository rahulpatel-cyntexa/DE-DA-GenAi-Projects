# HungryHop — Saffron Shield (GenAI Capstone)

End-to-end delivery system for HungryHop, a food-delivery company: bronze
Auto Loader ingestion, a declarative silver pipeline, a policy-free gold
layer, governance (column masks + grants), an analytics star schema, a GenAI
support agent with tools and guardrails, a multi-agent adjudication layer,
and a dev/prod bundle deploy with a support chat app.

Every notebook takes its catalog from a `catalog` **widget** (default `hop`);
the pipeline takes it from its `catalog` **parameter**. No notebook or
pipeline code contains a static catalog name.

## Setup

1. Workspace objects used by this project:
   - Catalogs: `hop` (main), `hop_dev` and `hop_prod` (bundle targets, R15).
   - SQL warehouse: a serverless warehouse (id `933ecd839574cf8e`); the
     support app and the grader use it to run SQL.
   - Vector Search endpoint + index `hop.genai.sop_chunks_idx` (built by
     `nootbooks/05_genai`).
2. Upload the assignment data pack to `/Volumes/hop/raw/landing/`
   (`customers`, `riders`, `zones`, `restaurants_cdc`, `support_tickets`,
   `sop_docs`, `order_events`) and the requirements PDF + benchmarks to
   `/Volumes/hop/bronze/project_vol/`.
3. Run `nootbooks/00_setup` once: it creates the catalogs and schemas.
4. The agent's table functions live in `hop.genai`:
   `lookup_order(order_id)`, `search_sop(query)`, `decide_compensation(...)`.

## Run order

1. `nootbooks/00_setup` — catalogs, schemas.
2. `hop_ingest` job (file-arrival trigger on
   `/Volumes/hop/raw/landing/order_events/`) runs `nootbooks/01_bronze` —
   Auto Loader into `<catalog>.bronze.order_events`.
3. `hop_pipeline` (Lakeflow Spark Declarative Pipeline, serverless, catalog
   `hop`, schema `silver`) — dedup, order rebuild, quarantine, SCD2 restaurant
   history. The pipeline parameter `catalog` (value `hop`) locates the bronze
   source tables.
4. `nootbooks/02_gold` — builds `<catalog>.gold.orders_enriched` from the
   widget `catalog` (default `hop`).
5. `nootbooks/03_gov` — column mask, admin users, proof views.
6. `nootbooks/04_analytics` — star schema + `mv_orders` metric view.
7. `nootbooks/05_genai` — SOP chunks, vector index, table functions, the R13
   agent with tools + guardrails, the R14 multi-agent supervisor, and the
   trace/evidence files under `agent/traces/` and `evidence/`.

## Bundle deploy

`databricks.yml` deploys the same system to a development and a production
environment, each with its own catalog (`hop_dev` / `hop_prod`):

- the silver pipeline (source under `hop_pipeline/transformations/`), reading
  the shared bronze tables through the `catalog` pipeline parameter
- the `hop_daily` job: runs the pipeline, then `nootbooks/02_gold` with the
  target's catalog, producing `<catalog>.gold.orders_enriched`

`hop-support-app` is deployed standalone (see ## App): this workspace is at
the Free Edition limit of 3 apps, so it exists once as a workspace app rather
than being created per bundle target.

All compute is serverless. Command sequence (captured in
`evidence/r15_bundle_log.txt`):

```bash
databricks bundle validate --target dev
databricks bundle deploy  --target dev
databricks bundle run hop_daily --target dev
databricks bundle validate --target prod
databricks bundle deploy  --target prod
databricks bundle run hop_daily --target prod
```

## App

`hop-support-app` is a small chat app for support staff (source in `app/`).
It uses the agent's tools — `hop.genai.lookup_order` and
`hop.genai.search_sop` — through the serverless SQL warehouse, and the same
deterministic guardrails as the R13 notebook: no personal data, no off-topic
questions, no promising compensation before checking the order facts. Ask
"What's the status of order ORD-40123?" or "How late does an Instant order have
to be before the customer gets a coupon?". A tool trace under the answer shows
which tool was called.

It is a single workspace app (not a per-target bundle resource, because of the
workspace's 3-app limit). To repeat this setup on a fresh workspace:

1. Create the app from the `app/` folder (Apps UI or `databricks apps create`),
   then deploy the `app/` folder as its source and start it.
2. Give the app's service principal `CAN_USE` on the SQL warehouse, plus Unity
   Catalog grants on `hop`: USE CATALOG; USE SCHEMA + SELECT on
   `hop.genai` (functions), `hop.gold.orders_enriched`,
   `hop.silver.support_tickets`, and EXECUTE on the three `hop.genai`
   functions.
3. Its env vars (`app/app.yaml`): `DATABRICKS_WAREHOUSE_ID`, `HOP_CATALOG=hop`.

Free Edition stops an app after 24 hours — start it again before grading.

## Grade

Run the grader from the Git folder (`grader/00_grader`); it writes
`evidence/scorecard.json`. Commit the evidence files and
`evidence/scorecard.json`, then tag the final commit `submission`.
