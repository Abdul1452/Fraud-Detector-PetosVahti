# Synthetic Generator — Assumptions and Sources

*Audience: anyone judging how much the evaluation numbers can be trusted. Code: [`src/petosvahti/generator/`](../../src/petosvahti/generator/). Citations `[Rn]` resolve in [`docs/references.md`](../references.md).*

The generator is the project's biggest source of optimism (risk R3): it encodes my beliefs about Finnish payment behaviour and fraud, and the model is evaluated against those same beliefs. This page separates what is **sourced** (qualitative structure of the Finnish market) from what is **assumed** (every numeric parameter). No parameter was fitted to official statistics; Bank of Finland payment statistics [R16] are the natural calibration source if this were taken further.

## Sourced structure

| Generator behaviour | Basis |
|---|---|
| Five rails: card, online bank transfer, SEPA Instant, Siirto, MobilePay | Finnish payment mix [R11][R15]; Siirto as OP + Nordea phone-number payments [R12][R13]; Vipps MobilePay for P2P [R14] |
| Online bank transfers as a major e-commerce rail, not only cards | ≈ 37–39 % of Finnish e-commerce [R15] |
| Instant rails treated as irrevocable within seconds | Instant Payments Regulation, ≤ 10 s settlement [R1][R2] |
| APP ("safe account") scam from the victim's own device, passing strong authentication | Manipulation fraud is not stopped by SCA or Verification of Payee [R3][R4]; PSR liability focus [R5][R6] |
| Strong e-ID culture pushes fraud towards manipulation rather than identity theft | Nordic payments report [R11] |
| Format-valid FI IBANs on the non-allocated bank code `799`; public chain names as payee labels only | GDPR: synthetic data only [R9]; regulatory context §4 |

## Assumed parameters (hand-set, not fitted)

| Parameter | Value | Where |
|---|---|---|
| Activity per customer | 1.5–6 transactions/day, uniform | `simulator.py` `_make_customer` |
| Daily rhythm | Fixed Helsinki-hour weights: quiet 01–05, peaks at lunch and 17–18 | `HOUR_WEIGHTS` |
| Spending level | Log-normal personal factor (σ = 0.35) × merchant median; amounts log-normal (σ 0.5–0.8) | `_amount` |
| Merchants | 8–14 everyday chains per customer, Zipf-like preference (weight 1/(k+1)^0.8) | `_make_customer` |
| Legit mix | 70 % usual merchants, 10 % new merchant, 12 % friends (P2P), 3 % second-hand from strangers, 1.5 % big-ticket, 1 % large instant transfer to family | `_legit_tx` |
| Rent | Monthly, fixed day, ~€850 × √spend factor, online bank | `_rent_tx` |
| Devices | 60 % one device, 40 % two; 0.2 % chance per payment of a new phone | `_device` |
| Travel | 10 % of customers take one 3–7-day trip abroad | `_make_customer` |
| Fraud rate | 3.5 incidents per 1 000 customers per day in training (≈ 0.4 % of transactions); 12 in the live demo | `TrainConfig`, `Settings` |
| Fraud mix | APP scam 40 %, account takeover 35 %, card testing 25 % | `PATTERN_MIX` |
| APP scam | 1–3 transfers, median €2 500 (€300–15 000), Siirto or SEPA Instant, victim's own device, 60 % in 17–22 h | `_push_incident` |
| Account takeover | 1–4 transfers, median €1 500, new device, 60 % from abroad, 50 % at night | `_push_incident` |
| Card testing | 5–14 card charges of €0.50–4 at random web shops, 10–60 s apart, new device, 70 % foreign | `_push_incident` |

## Known blind spots

- **Stationary behaviour.** One month, no seasonality, no salary-day or holiday effects, no gradual behaviour change: drift monitoring is tested, but never challenged by real drift.
- **Fraud does not adapt.** Real fraudsters probe thresholds and copy legitimate patterns; these typologies never change.
- **Independent customers.** No households, shared devices, mule networks or merchant compromise affecting many customers at once.
- **Labels are perfect and immediate.** Real labels arrive weeks late, and many frauds are never reported.

Each of these makes the evaluation numbers look better than they would on real traffic, which is why every report and the README state that the numbers prove the pipeline, not real-world performance.
