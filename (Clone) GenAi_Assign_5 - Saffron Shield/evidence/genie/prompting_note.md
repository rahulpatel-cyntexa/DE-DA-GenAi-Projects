# R8 Prompting Note — HungryHop Genie Space

**Space:** Hop Analytics Data Warehouse Overview (`01f1ed60cf62184a93245897b697d841`)
**Source tables:** `hop.analytics.fact_orders` (star schema: dim_date, dim_customer, dim_zone, dim_restaurant) and the metric view `hop.analytics.mv_orders`.

## Benchmark naming

The requirements PDF labels this section's questions **B8.1–B8.10**; the benchmark
file (`genie_benchmarks.json`, loaded into the space) numbers them **B01–B10**.
The mapping is 1:1 in order:

| PDF | Benchmark file | Question |
| --- | --- | --- |
| B8.1 | B01 | How many orders were placed in August 2026? |
| B8.2 | B02 | What is the cancellation rate in each city? |
| B8.3 | B03 | What share of delivered Instant orders were late? |
| B8.4 | B04 | What share of delivered Standard orders were late? |
| B8.5 | B05 | What is the average delivery time in minutes of delivered orders for each delivery class? |
| B8.6 | B06 | Which restaurant (restaurant_id) had the most delivered orders? |
| B8.7 | B07 | What was the total value of delivered orders for each customer tier? |
| B8.8 | B08 | How many delivered orders went to each zone type in July 2026? |
| B8.9 | B09 | What is the late rate of delivered orders in each city? |
| B8.10 | B10 | How many hop_pro customers placed at least one order? |

All 10 ran in agent mode (run `01f1ed63a66b1f7da451776fd192a5fb`) and scored 100.
Every answer is produced by a single SELECT statement — see `benchmark_run.json`.

## Prompting guidance baked into the space

- **Late definition (the key rule).** An order is late when it was *delivered* and the
  actual delivery ran past the promised window by more than the class allowance,
  **measured from order acceptance**: **5 minutes for instant, 20 minutes for standard**.
  Cancelled orders are never late and are excluded from late-rate denominators.
  The space instructions state this rule and carry a reusable
  `Late delivered orders` SQL filter snippet.
- **Trusted model first.** For class-level headline metrics the instructions steer the
  model to the metric view `hop.analytics.mv_orders` with `MEASURE(...)` (e.g. B05),
  instead of recomputing from `fact_orders`.
- **Pre-defined joins.** fact_orders → dim_date / dim_zone / dim_customer /
  dim_restaurant relationships are registered as join snippets; the model must use
  them rather than invent keys. City = delivery-zone city; tier comes from dim_customer.
- **Worked examples.** Four example SQL pairs are saved (instant late share, late rate
  by city, orders in a month via `dim_date.month_start`, headline metrics via
  `MEASURE()`).
- **Rates** are fractions 0–1 rounded to 4 dp; money is rupees; data window is
  2026-06-01 → 2026-08-31 (frozen as-of 2026-08-31).
