# Fraud scoring rules

The lakehouse uses a transparent rule engine (`src/fraud_pipeline/scoring.py`) so every alert can be
explained to an analyst. Each rule that fires adds its weight to the transaction's `risk_score`
(capped at 100), and the names of the fired rules are kept in the `reason_codes` column.

## Rules

| Rule | Weight | Fires when |
| ---- | ------ | ---------- |
| `rule_high_amount` | 25 | `amount >= 2500.0` (`HIGH_AMOUNT_THRESHOLD`) |
| `rule_velocity` | 25 | more than 5 transactions (`VELOCITY_LIMIT`) on the card in the trailing hour |
| `rule_amount_outlier` | 20 | `amount_zscore >= 3.0` (`AMOUNT_OUTLIER_ZSCORE`) versus the customer's own history |
| `rule_impossible_travel` | 30 | `implied_speed_kmh > 900.0` (`MAX_PLAUSIBLE_SPEED_KMH`) between consecutive transactions |
| `rule_night_ecom` | 10 | e-commerce transaction at night (`is_night = 1` and `channel = 'ECOM'`), where night is `NIGHT_START_HOUR` to `NIGHT_END_HOUR` |

Every threshold above, the risk bands below and the night window live in `src/fraud_pipeline/config.py`, so
they can be reviewed and tuned in one place without touching the scoring code.

## Risk bands

| Band | Score |
| ---- | ----- |
| LOW | 0-29 |
| MEDIUM | 30-59 (`RISK_MEDIUM_THRESHOLD` and above) |
| HIGH | 60-79 (`RISK_ALERT_THRESHOLD` and above) |
| CRITICAL | 80-100 (`RISK_CRITICAL_THRESHOLD` and above) |

A transaction becomes an alert (`is_alert = 1`) at a score of 60 or higher.

## Why rules and not a model

Rules keep every decision auditable, which matters for a fraud workflow. The score columns also act
as a baseline: `src/fraud_pipeline/ml.py` fits a logistic regression on the same features and reports
its AUC next to the rule score's, so "the model is better" is a measured claim rather than a hunch.
