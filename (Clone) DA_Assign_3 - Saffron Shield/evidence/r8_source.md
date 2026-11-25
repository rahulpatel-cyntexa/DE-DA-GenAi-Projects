
# R8 — Source Catalog: `claims_lakebase`

## What it is
`claims_lakebase` is a **Lakebase (Databricks managed Postgres) catalog** — securable kind `CATALOG_MANAGED_POSTGRESQL`, catalog type `MANAGED_ONLINE_CATALOG`, state **ACTIVE**. Created **16 Nov 2026** by `rahulpatel@cyntexa.com` (also the owner). It is not a Delta catalog: its tables are Postgres tables surfaced into Unity Catalog through the managed connection `managed-database-catalog-acef7a46-c4f4-4ed1-a027-7e2e46afa529` (query federation, POSTGRESQL format).

## Backing Lakebase resources
* Project: `1e008077-ae79-4d03-86ae-21a72f221d74`
* Branch: `br-damp-wind-d8t4awx4`
* Postgres database: `databricks_postgres` (branch default)
* Isolation mode: OPEN

## Schemas
* `public` — user tables (2 tables, below)
* `information_schema`, `pg_catalog`, `__db_system` — Postgres system schemas (introspection only)

## Tables

### 1. `claims_lakebase.public.provider_directory` — 40 rows
Provider directory of the same 40 network hospitals (HOS-001 … HOS-040) as the claims project. Contact, accreditation and capacity attributes live here as Postgres types:

| column | type |
| --- | --- |
| hospital_id | text |
| contact_name | text |
| contact_phone | text |
| contact_email | text |
| accreditation | text |
| accredited_until | date |
| bed_count | integer |
| emergency_24x7 | boolean |

Sample (verified via federation): HOS-001 NABH 498 beds emergency=true; HOS-003 NABH-Entry 181 beds.

### 2. `claims_lakebase.public.playing_with_lakebase_claims` — 0 rows
Scratch table from trying out Lakebase: `id integer`, `name text`, `value real`. Empty — no claims data.

## How it is used
* Read from the Databricks side via UC federation: `claims_lakebase.public.*` tables are FOREIGN and can be SELECTed from any SQL warehouse or serverless compute (row counts above were verified this way: `SELECT count(*) FROM claims_lakebase.public.provider_directory` returns 40).
* Writes and DDL happen in Postgres (Lakebase endpoint), not through Unity Catalog.
* Relation to the claims lakehouse: same hospital universe (40 HOS-xxx ids); contact, accreditation and bed details live here in Postgres, while the analytics star schema (`claims.analytics`) keeps only hospital name, city, state and city_tier.
