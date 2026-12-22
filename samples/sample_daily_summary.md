# Daily Log Monitoring Summary (2026-12-22)

Generated at: `2026-12-22T09:20:16.982320Z`

## Totals

| Metric | Count |
| --- | ---: |
| Processed events | 20 |
| Info events | 11 |
| Warning events | 5 |
| Error & Critical events | 4 |
| Rejected (malformed/invalid) | 2 |
| Duplicates skipped (idempotent) | 1 |
| Transient retry attempts | 3 |
| Dead-letter queue (DLQ) messages | 1 |

## Events by Severity

| Severity | Count |
| --- | ---: |
| ERROR | 4 |
| INFO | 11 |
| WARNING | 5 |

## Events by Service

| Service | Total | Errors/Critical |
| --- | ---: | ---: |
| `auth-service` | 8 | 1 |
| `inventory-service` | 3 | 1 |
| `order-service` | 3 | 0 |
| `payment-service` | 3 | 1 |
| `shipping-service` | 3 | 1 |

## Errors by Category

| Category | Count |
| --- | ---: |
| `auth` | 1 |
| `database` | 1 |
| `payment` | 1 |
| `validation` | 1 |

## Rejected Events by Reason

| Reason | Count |
| --- | ---: |
| `malformed_json` | 1 |
| `missing_fields` | 1 |
