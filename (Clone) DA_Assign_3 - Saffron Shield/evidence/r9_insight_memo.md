
# R9 — Insight Memo: HOS-017 vs HOS-022 (Simpsons paradox)

Source: `claims.analytics.r9_paradox` — 6 rows, read 17 Nov 2026 (no tables modified).

| hospital_id | claim_type | decided_count | rejected_count | rejection_rate |
| --- | --- | --- | --- | --- |
| HOS-017 | ALL | 100 | 21 | 0.21 |
| HOS-017 | cashless |20 | 1 | 0.05 |
| HOS-017 | reimbursement | 80 | 20 | 0.25 |
| HOS-022 | ALL | 100 | 11 | 0.11 |
| HOS-022 | cashless | 80 | 5 | 0.0625 |
| HOS-022 | reimbursement } 20 | 6 | 0.30 |

## Question
Which hospital rejects more claims — HOS-017 or HOS-022?

## Overall On the ALL rows, HOS-017 rejected 21 of its 100 decided claims (rejection rate 0.21) while HOS-022 rejected 11 of 100 (0.11). HOS-017 looks like the worse hospital — nearly double the rejection rate.

## Split by claim typeWithin each claim type, HOS-022 is worse in both:
* Cashless — HOS-017: 1 rejected of 20 decided (0.05); HOS-022: 5 rejected of 80 decided (0.0625).
** Reimbursement — HOS-017: 20 rejected of 80 decided (0.25); HOS-022: 6 rejected of 20 decided (0.30).

Mix of decided claims: HOS-017 is 20% cashless / 80% reimbursement; HOS-022 is 80% cashless / 20% reimbursement.

## Why the overall number misleads
This reversal is Simpson's paradox: HOS-022 has the higher rejection rate in both claim types, yet the lower overall rate. The cause is the opposite claim-type mix. Reimbursement is the high-rejection type (0.25 for HOS-017, 0.30 for HOS-022) and cashless the low-rejection type (0.05 and 0.0625). HOS-017 is dominated by reimbursement (80 of its 100 decided claims), which pushes its overall rate up to 0.21; HOS-022 is dominated by cashless (80 of 100), which pulls its overall rate down to 0.11. In HOS-017, 20 of the 21 rejections are reimbursement claims — the mix, not claim handling, drives the overall gap.

## Recommendation
Do not rank hospitals on the overall rate alone. Compare rejection rates within claim type and account for mix — on that view, HOS-022 is the worse performer in both cashless (0.0625 vs 0.05) and reimbursement (0.30 vs 0.25) and is the hospital to review for claim handling. The high overall rate of HOS-017 (0.21) is a mix effect from its 80% reimbursement volume, not evidence of worse handling.
