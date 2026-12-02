# R5 — Lineage answer: downstream tables of hop.raw.customers.phone

The column mask `mask_contact` (function `hop.gov.mask_contact`) is applied to the
`phone` and `email` columns of `hop.raw.customers`.

The downstream tables of `hop.raw.customers.phone` — the tables that read from it — are:

1. `hop.gov.proof_customers_admin`
2. `hop.gov.proof_customers_masked`

Both were created with `CREATE TABLE AS SELECT` from `hop.raw.customers`:

- `hop.gov.proof_customers_admin` was created while the querying user was listed in
  `hop.gov.admin_users`, so it stores the full values the admin sees.
- `hop.gov.proof_customers_masked` was created while the querying user was not listed
  in `hop.gov.admin_users`, so the column mask applied and it stores masked values
  (four stars then the last 4 characters).

Upstream of `hop.raw.customers` is `hop.bronze.customers` (the as-loaded copy).
