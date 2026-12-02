# R9 — Insight memo: did delivery get faster?

Source: `hop.analytics.r9_mix_shift` (built from `hop.analytics.fact_orders` x `dim_date`; **delivered orders only**; `all` = instant + standard combined). Minutes are average `actual_minutes` (acceptance → delivery), unrounded in the table and rounded to 2 dp here.

## Question

A manager says average delivery time improved from July to August. Is that true? Show the numbers behind the claim, overall and by delivery class, and say what really happened.

## Overall

The headline number agrees with the manager: average actual delivery time fell from **31.92 minutes in 2026-07** to **24.25 minutes in 2026-08** — an improvement of **7.67 minutes (−24.03%)** — on essentially flat delivered volume (4,699 → 4,617 delivered orders).

## By delivery class

| delivery_class | 2026-07 orders | 2026-07 avg min | 2026-08 orders | 2026-08 avg min | change |
| --- | --- | --- | --- | --- | --- |
| instant | 934 | 11.45 | 2,480 | 12.21 | **+0.76 min (+6.65%) — slower** |
| standard | 3,765 | 37.00 | 2,137 | 38.23 | **+1.23 min (+3.32%) — slower** |
| all | 4,699 | 31.92 | 4,617 | 24.25 | −7.67 min (−24.03%) — "faster" |

Both classes individually got **slower** from 2026-07 to 2026-08. Only the blended `all` row improved.

## Why the overall number misleads

The overall average fell because the **mix shifted**, not because deliveries sped up. Instant orders were **19.88%** of delivered orders in 2026-07 (934 of 4,699) but **53.71%** in 2026-08 (2,480 of 4,617). Instant deliveries average ~12 minutes and standard ~37–38 minutes, so moving more than half the volume into the fast class mechanically drags the blended average down.

Counterfactual: holding August's per-class performance fixed but keeping July's 19.88% instant share, the 2026-08 overall average would have been ≈ **33.06 minutes — worse than July's 31.92**, not better. This is Simpson's paradox: every class got slower, yet the overall number improved purely through composition. Reporting only the overall figure would credit the operation for an improvement that did not happen, and would hide that customers in **both** classes now wait longer.

## Recommendation

* Stop steering the business on the blended average. Manage and report **instant and standard separately**, each against its own target.
* Always publish the **class mix** next to any overall figure, so a mix shift can never masquerade as a performance gain.
* Investigate why each class slowed (+6.65% instant, +3.32% standard between 2026-07 and 2026-08) **before** scaling the instant program further — pushing more instant volume would keep flattering the overall number while both customer groups wait longer.
* If one KPI is required, prefer a class-normalised measure such as average minutes past promise (or late rate) per class, which is far less sensitive to mix than raw average minutes.
