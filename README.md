# Serverless Log Processing & Monitoring System

An event-driven e-commerce log processing pipeline built with **Python**, **AWS Lambda**, **Amazon S3**, **Amazon SQS (+ DLQ)**, **CloudWatch concepts**, **Terraform**, **LocalStack Community**, and **GitHub Actions** — designed to run completely free with zero paid cloud deployment required.

> **Important Simulation Note:** All verified runs and sample outputs in this repository were executed **locally using a Python SQS/S3/DLQ simulator and LocalStack Community `3.8.1` (Docker)** — **not** on a live AWS account. Terraform definitions are provided for repeatable IaC and CI validation (`fmt`, `init -backend=false`, `validate`).

## Architecture & Event Flow

```mermaid
flowchart LR
    P["Python Log Producer<br/>(producer/generate_logs.py)"] -->|"JSON events<br/>(+ raw archive)"| Q["Amazon SQS<br/>Log Queue"]
    Q -->|"Batch + partial<br/>batch failures"| L["AWS Lambda Processor<br/>(lambda/handler.py)"]
    L -->|"maxReceiveCount = 3<br/>exhausted"| DLQ["Amazon SQS<br/>Dead-Letter Queue"]
    L -->|"raw/YYYY/MM/DD/service/"| S3R["Amazon S3<br/>Raw Logs Bucket"]
    L -->|"processed/, errors/,<br/>rejected/, dedup/"| S3P["Amazon S3<br/>Processed Bucket"]
    L -->|"EMF logs &<br/>PutMetricData"| CW["Amazon CloudWatch<br/>Logs, Alarms & Dashboard"]
    S3P --> S["Daily Summary<br/>(consumer/daily_summary.py)"]
    DLQ --> S
```

### Service Responsibilities

| Component | Local Simulation / AWS Resource | Responsibility |
| --- | --- | --- |
| **Event Producer** | `producer/generate_logs.py` | Generates structured e-commerce JSON logs (`INFO`, `WARNING`, `ERROR`, `CRITICAL`) plus optional anomalies (malformed JSON, missing fields, duplicates, transient errors). |
| **Queue & DLQ** | `aws_sqs_queue.logs` / `aws_sqs_queue.dlq` | Buffers events asynchronously, decouples ingestion from processing, retries failed records up to `maxReceiveCount = 3`, and isolates poison messages in a DLQ. |
| **Processor** | `lambda/handler.py` (`aws_lambda_function.processor`) | Validates schema, enforces idempotency (`dedup/<event_id>.json`), categorizes errors, archives raw logs, writes processed/error/rejected records, and returns `batchItemFailures`. |
| **Object Storage** | `aws_s3_bucket.raw_logs` / `processed_logs` | Stores raw and processed JSON records partitioned by `YYYY/MM/DD/<service>/<event_id>.json` with encryption, public access blocks, and expiration lifecycle rules. |
| **Monitoring** | CloudWatch Logs, Metric Alarms & Dashboard | Tracks `EventsReceived`, `EventsProcessed`, `WarningEvents`, `ErrorEvents`, `DuplicateEvents`, `MalformedEvents`, `ProcessingFailures`, and DLQ depth. |
| **IaC** | `terraform/` | Declares S3, SQS, DLQ, least-privilege IAM role/policy, Lambda, event source mapping, CloudWatch alarms, and dashboard. |
| **CI Pipeline** | `.github/workflows/ci.yml` | Runs `flake8`, `pytest --cov`, an offline smoke test publishing the daily summary artifact, and `terraform fmt`/`validate`. |

## Repository Structure

```text
project-02-serverless-log-monitor/
├── producer/
│   ├── __init__.py
│   └── generate_logs.py            # E-commerce JSON log generator (file / stdout / SQS)
├── lambda/
│   ├── handler.py                  # SQS Lambda handler with batchItemFailures
│   ├── validator.py                # Schema validation & error categorization
│   ├── storage.py                  # S3, local-disk, and in-memory ObjectStore backends
│   └── metrics.py                  # CloudWatch EMF log + PutMetricData emitter
├── consumer/
│   ├── __init__.py
│   ├── local_runner.py             # Offline SQS/DLQ simulator & LocalStack consumer
│   ├── daily_summary.py            # Daily JSON + Markdown operations report generator
│   └── setup_localstack.py         # Idempotent LocalStack bucket/queue/DLQ bootstrap
├── tests/
│   ├── test_producer.py            # Producer schema & anomaly tests
│   ├── test_handler.py             # Validation, dedup, retry, metrics & S3 layout tests
│   └── test_consumer_and_summary.py # End-to-end SQS->Lambda->DLQ & summary tests
├── terraform/
│   ├── versions.tf
│   ├── variables.tf
│   ├── main.tf                     # S3, SQS+DLQ, IAM, Lambda, CloudWatch
│   ├── outputs.tf
│   ├── terraform.tfvars.example
│   └── localstack_override.tf.example
├── samples/
│   ├── log_schema.json
│   ├── sample_events.jsonl
│   ├── sample_processed_record.json
│   ├── sample_daily_summary.json
│   └── sample_daily_summary.md
├── .github/workflows/ci.yml
├── docker-compose.yml              # LocalStack Community (port 4566)
├── .flake8
├── pytest.ini
├── requirements.txt
└── requirements-dev.txt
```

## Quick Start (Zero-Cost Local Setup)

### 1. Create a virtual environment & install dependencies

```powershell
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
# Linux/macOS:
# source .venv/bin/activate

pip install -r requirements-dev.txt
```

### 2. Run linting & automated tests

```powershell
flake8 .
pytest --cov=producer --cov=lambda --cov=consumer --cov-report=term-missing
```

### 3. Run the offline SQS → Lambda → S3 → DLQ simulation

```powershell
python -m producer.generate_logs --count 20 --seed 42 --include-anomalies --output samples/sample_events.jsonl
python -m consumer.local_runner --mode offline --input samples/sample_events.jsonl --clean --summary-json local_output/daily_summary.json --summary-md local_output/daily_summary.md
```

Inspect the S3-mirrored folder structure created under `local_s3/`:

- `local_s3/ecommerce-logs-raw/raw/YYYY/MM/DD/<service>/<event_id>.json`
- `local_s3/ecommerce-logs-processed/processed/YYYY/MM/DD/<service>/<event_id>.json`
- `local_s3/ecommerce-logs-processed/errors/YYYY/MM/DD/<service>/<event_id>.json`
- `local_s3/ecommerce-logs-processed/rejected/YYYY/MM/DD/<message_id>.json`
- `local_s3/ecommerce-logs-processed/dedup/<event_id>.json`
- `local_s3/ecommerce-logs-processed/dlq/<message_id>.json`

### 4. Optional: Run against LocalStack Community (Docker)

```powershell
docker compose up -d
python -m consumer.setup_localstack
```

Use the printed `queue_url` to send events and consume them through LocalStack SQS/S3/CloudWatch:

```powershell
python -m producer.generate_logs --count 20 --include-anomalies --mode sqs --queue-url "<queue_url>" --raw-bucket ecommerce-logs-raw --endpoint-url http://localhost:4566
python -m consumer.local_runner --mode localstack --queue-url "<queue_url>" --endpoint-url http://localhost:4566
```

Tear down when finished:

```powershell
docker compose down -v
```

### 5. Validate Terraform (No AWS Account Needed)

```powershell
terraform fmt -check -recursive terraform
terraform -chdir=terraform init -backend=false
terraform -chdir=terraform validate
```

To target LocalStack with Terraform, copy `terraform/localstack_override.tf.example` to `terraform/override.tf` (gitignored so credentials/overrides are never committed).

## Verified Evidence (Offline Simulation)

- **Linter:** `flake8 .` passed with 0 errors.
- **Tests:** `pytest` passed **24/24** tests (covering schema validation, error categorization, date/service S3 keys, CloudWatch metric emission + publish-failure resilience, idempotency/deduplication, malformed payloads, transient retries, DLQ redrive after 3 attempts, and daily summary generation).
- **Offline run outcomes** (20 valid events + 1 malformed JSON + 1 missing fields + 1 duplicate + 1 transient retry error):
  - `processed`: **20** (11 `INFO`, 5 `WARNING`, 4 `ERROR` across `auth`, `database`, `payment`, `validation`)
  - `rejected`: **2** (`malformed_json`: 1, `missing_fields`: 1)
  - `duplicate`: **1** (skipped via `dedup/<event_id>.json`)
  - `failed` (retried): **3** attempts → **1** message moved to the DLQ

### Verified Evidence (LocalStack Community 3.8.1 via Docker)

- Bootstrapped `ecommerce-logs-raw`, `ecommerce-logs-processed`, `ecommerce-logs-queue` (`maxReceiveCount = 3`), `ecommerce-logs-dlq`, and `/aws/lambda/ecommerce-log-processor`.
- Published **24** events to LocalStack SQS & S3 and consumed across 3 retry passes (12s visibility timeout).
- Confirmed in LocalStack:
  - `ecommerce-logs-raw`: **23** objects
  - `ecommerce-logs-processed`: `dedup`: **20**, `errors`: **4**, `processed`: **20**, `rejected`: **2**
  - `ecommerce-logs-dlq`: **1** message redriven (`evt-transient-retry`, `payment-service`)
  - CloudWatch log group `/aws/lambda/ecommerce-log-processor` created; EMF metric JSON logs emitted for every batch. *(Note: `boto3 1.45.6` defaults CloudWatch `PutMetricData` to `smithy-rpc-v2-cbor`, which LocalStack `3.8.1` rejects; `lambda/metrics.py` logs a warning and continues without aborting ingestion.)*

### Screenshots

#### GitHub Actions CI Pipeline (All 3 Jobs Passing)
![GitHub Actions passing CI pipeline](docs/screenshots/github-actions-passing.png)

#### Offline SQS → Lambda → S3 → DLQ Simulation
![Offline SQS to Lambda to S3 and DLQ simulation output](docs/screenshots/offline-pipeline-dlq.png)

#### Linting & Unit Tests (`flake8` + `pytest`, 24/24 Passed)
![flake8 and pytest output](docs/screenshots/pytest-and-flake8.png)

#### LocalStack Community 3.8.1 (Docker) End-to-End Run
![LocalStack Docker verification output](docs/screenshots/localstack-docker-run.png)

### Sample Processed Error Record

Full file: [sample_processed_record.json](samples/sample_processed_record.json)

```json
{
  "event_id": "evt-988420cadec0",
  "timestamp": "2026-12-22T10:04:32Z",
  "service": "auth-service",
  "severity": "ERROR",
  "message": "Authentication token validation failed",
  "user_id": "usr-5554",
  "trace_id": "trc-3660e7e2",
  "metadata": {
    "region": "us-east-1",
    "env": "local-sim"
  },
  "status": "processed",
  "is_error": true,
  "is_warning": false,
  "error_category": "auth",
  "message_id": "msg-0017-adc229",
  "receive_count": 1,
  "raw_key": "raw/2026/12/22/auth-service/evt-988420cadec0.json",
  "processed_at": "2026-12-22T09:20:16.542548Z"
}
```

### Sample Daily Summary

Full report: [sample_daily_summary.md](samples/sample_daily_summary.md) | [sample_daily_summary.json](samples/sample_daily_summary.json)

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

## Cost Safety Note

- Do **not** deploy live AWS resources just for screenshots.
- Always test locally first using the offline simulator or LocalStack Community.
- Never commit AWS access keys, `terraform.tfstate`, or `override.tf`.

## Resume-Ready Entry

**Serverless Log Processing & Monitoring System (Python, AWS Serverless Patterns, Terraform)**
- Designed an event-driven log-processing workflow using Python, Lambda, S3, and SQS (+ DLQ) patterns to decouple event ingestion, processing, and storage.
- Implemented schema validation, severity classification, error categorization, S3-backed deduplication, partial batch failure retries, and CloudWatch EMF metrics/alarms for operational visibility.
- Authored Terraform IaC with least-privilege IAM, automated testing with `pytest` and GitHub Actions, and local AWS simulation (Python runner + LocalStack Community) to avoid paid cloud deployment.

**Interview explanation:**
> "I built this to understand how production systems handle logs and failures. Events are buffered in a queue and handled by a function. This separates the components and gives us a way to retry failures, isolate poison messages in a dead-letter queue, protect against duplicates, and monitor processing."
