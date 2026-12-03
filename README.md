# Serverless S3 data lake with quality checks — PoC #2

A deployable **AWS CDK TypeScript** proof of concept for a small batch data lake, featuring a bounded public Chicago taxi-trip sample, Spark validation, partitioned Parquet, rejected-row audit, and Athena queries. This is infrastructure and code, **not a live demo**. A dev deployment and queries were verified on 2026-12-03; the dev stack is destroyed after testing, so no live resources are hosted. Cost, performance at scale, prod stage and scheduled runs have not been measured.

![Data lake quality architecture](https://raw.githubusercontent.com/dimawill/data-lake-quality-pipeline/main/images/data-lake-quality.svg)

## Architecture

```mermaid
flowchart LR
    SRC[Chicago public taxi CSV<br/>bounded 500 rows] -->|Python ingest + AWS CLI| RAW[(S3 raw/trips)]
    SCH[EventBridge Scheduler<br/>disabled by default] -.-> ETL[Glue 4.0 Spark ETL<br/>schema, null, range, duplicate checks]
    RAW --> ETL
    ETL --> GOOD[(S3 curated/trips<br/>Parquet by trip_date)]
    ETL --> BAD[(S3 rejected/trips<br/>Parquet + reason)]
    ETL --> QA[(S3 curated/quality/summary<br/>JSON per successful run)]
    GOOD --> CAT[Glue Data Catalog<br/>explicit tables + date projection]
    BAD --> CAT
    QA --> CAT
    CAT --> ATH[Athena workgroup<br/>1 GiB scan cap + S3 results]
    ETL --> EVT[EventBridge failure/timeout event]
    EVT --> CW[CloudWatch metric + alarm]
```

- **Four separate S3 buckets** (raw, curated, rejected, Athena results) use SSE-S3, all four block public access, deny HTTP, and expire data after 90, 365, 30, and 7 days respectively. Multipart uploads expire after 7 days. `dev` buckets have `DESTROY` policies but **must be emptied manually first**; `prod` buckets are `RETAIN` and persist after stack deletion. No `autoDeleteObjects` wildcard delete role.
- Ingestion (`scripts/ingest.py`) requests **at most 1,000 rows / 2 MB** from the City of Chicago [Taxi Trips (2013–2023)](https://data.cityofchicago.org/Transportation/Taxi-Trips-2013-2023-/wrvz-psew) public Socrata CSV API, then overwrites `raw/trips/sample.csv`. Only four fields are requested: `trip_id`, `trip_start_timestamp`, `trip_miles`, `fare`. Run the script from an AWS CLI profile with write access to the raw bucket. The external API is not under this repo's control and may change or be unavailable; no dataset is checked in. Source row order is deterministic within a given upstream snapshot, not guaranteed fixed across time.
- Glue 4.0 runs a Python 3 Spark job (`glue/job.py`), with pure Python rules in `glue/quality.py` passed via `--extra-py-files`. It checks the CSV header for required fields; row-level checks reject missing required values, invalid timestamps, timestamps outside 2010–2099, non-finite numbers, miles outside 0–1000, and fares outside 0–10000. For duplicate **valid** `trip_id`s it keeps the lexicographically first `(source_file, raw_record)` and rejects the rest. This is a deterministic tie-break for differing rows; identical rows' winning identity is immaterial. Invalid rows are counted separately. Only raw strings and a source path (no extra source fields) are included in the rejected Parquet. Input CSV with a missing required header fails the job, rather than silently accepting it. Malformed CSV rows are treated as missing values where Spark's permissive CSV parser permits; pathological quote/column-count corruption may not be distinguished from nulls. Harden CSV parser and data contracts before production use.
- Output `curated/trips/` is Parquet partitioned by `trip_date=YYYY-MM-DD`; `rejected/trips/` is Parquet with `reason`, and one JSON summary object is written under `curated/quality/summary/` on each successful run: processed, accepted, invalid, duplicates, rejected, rejection_rate. **Snapshot semantics:** each job reads all files under `raw/trips/` and overwrites both trip outputs; keep that prefix small. It does not support concurrent ingestion, transactional publication, or incremental CDC. A failed job may leave partial new output and no summary: review logs and rerun from raw. `maxConcurrentRuns=1` limits concurrent job runs, not simultaneous ingestion.
- Glue Data Catalog defines explicit external `trips`, `rejected_trips`, and `quality_reports` tables. Partition **projection** avoids crawler/`MSCK REPAIR` for date partitions. Athena workgroup enforces SSE-S3 query results, 1 GiB bytes-scanned cutoff per query and a separate 7-day results bucket. See `sql/queries.sql`, selecting workgroup and database for your stage. Athena permissions for human analysts are **not** provisioned; use a separate authorized principal with scoped workgroup, Glue catalog, and bucket access.
- EventBridge Scheduler weekly Monday 06:00 UTC trigger is **DISABLED** by default; enable it deliberately after verifying source ingestion and costs. EventBridge Glue FAILED/TIMEOUT events flow to a dedicated 30-day CloudWatch log group, metric filter and failure alarm. The alarm has **no notification action**: attach your own SNS/incident destination for production. EventBridge events are best-effort and this is not a substitute for monitoring `GetJobRun` status.

## Prerequisites, local verification, and deployment

Node.js **22**, npm, Python **3.11+** with pytest, AWS CLI v2 for ingestion, AWS credentials for deployment, and CDK bootstrap in an account/region you control. PySpark, boto3 and `awsglue` are provided by Glue 4.0 and are **not** required for the local pure-rule tests. The data is public but may still include unique trip IDs; restrict access to rejected/raw zones. No secret or AWS key is stored in this repository.

```bash
npm install
npm run lint
npm test
python -m pip install pytest
python -m pytest tests/test_quality.py tests/test_ingest.py -x -q
npm run synth -- -c stage=dev
npm run synth -- -c stage=prod

# With authorized credentials (bootstrap once per account/region):
npx cdk bootstrap aws://$AWS_ACCOUNT_ID/$AWS_REGION
npx cdk deploy DataLakeQuality-dev -c stage=dev
```

Outputs: `RawBucketName`, `CuratedBucketName`, `RejectedBucketName`, `AthenaResultsBucketName`, `DatabaseName`, `GlueJobName`, `WorkGroupName`. The stack uses `CDK_DEFAULT_ACCOUNT` / `CDK_DEFAULT_REGION` via the current AWS profile; dev/prod stages **do not** provide account isolation. Start with dev; deploy prod only with a separate account and retention review.

### Ingest, run, inspect

```bash
# Replace with deployed output, not a guessed bucket name:
python scripts/ingest.py --bucket "$RAW_BUCKET" --limit 500
aws glue start-job-run --job-name data-lake-quality-dev
# Capture returned JobRunId and wait for SUCCEEDED:
aws glue get-job-run --job-name data-lake-quality-dev --run-id "$JOB_RUN_ID" --query 'JobRun.JobRunState'
# Athena console: workgroup data-lake-quality-dev; database data_lake_quality_dev;
# run statements from sql/queries.sql. Look for quality/summary/<run-id>.json in curated bucket.
```

The CLI caller needs `s3:PutObject` to the raw bucket for ingestion; no end-user upload IAM principal is generated. Running without an uploaded CSV fails the Glue job (expected). Ingestion does **not** automatically start the job. The query file is illustrative; choose a `trip_date` range matching your sample (2013–2023), and Athena scans may incur charges. Don’t enable the schedule until an operator defines a repeatable ingestion cadence.

### Teardown

```bash
# Examine contents first; DEV only, destructive! Replace outputs with your actual bucket names:
for bucket in "$RAW_BUCKET" "$CURATED_BUCKET" "$REJECTED_BUCKET" "$ATHENA_RESULTS_BUCKET"; do
  aws s3 rm "s3://$bucket/" --recursive
done
npx cdk destroy DataLakeQuality-dev -c stage=dev
```

Do **not** run the above deletion loop for prod. Prod bucket data is retained when the stack is destroyed; record bucket names first, and remove retained buckets manually only after legal/backup approval. Verify no active queries or Glue runs. CDK bootstrap assets and any CloudWatch log groups outside this stack may continue to incur charges.

## CI/CD security

`.github/workflows/ci.yml` runs lint, TypeScript assertion tests, Python unit tests and dev synth on pushes/PRs. Deployment runs **only** with `workflow_dispatch`; configure GitHub environments `dev`/`prod` (approval for prod), environment variable `AWS_REGION`, and environment secret `AWS_DEPLOY_ROLE_ARN`. Configure IAM OIDC trust restricted to the repo, approved environment and intended refs; scope deploy permissions to the target account/stack/CDK asset bucket. The deploy role needs CloudFormation/CDK bootstrap, S3, Glue, Scheduler, Athena, EventBridge, Logs, CloudWatch, and IAM permissions for provisioning. No long-lived AWS keys. CI environment approvals, role trust and account billing alerts must be configured outside this repo.

## Well-Architected review (design-time, not an audit)

**Operational Excellence** — Repeatable CDK and local tests, manual deployment gate, per-run summary and alarm. Add runbooks, SNS action, dashboards and an automated end-to-end deployed test before production.

**Security** — SSE-S3, TLS-only, blocked public access, least-privilege runtime bucket/prefix access, dedicated scheduler role, bounded Athena results. SSE-S3 is not a customer-managed KMS key; no bucket versioning or classification enforcement; raw/rejected access should be tightly governed. AWS principal permissions for ingestion and Athena users must be configured separately.

**Reliability** — Raw copy supports reruns and valid records are deduplicated. Overwrite is **not atomic**; a failed run can partially replace a snapshot, and expiration deletes data even if an incident is ongoing. Add versioning, staged publication, recovery drills and lifecycle review before production.

**Performance Efficiency** — Parquet and date partition projection reduce Athena scans for filtered queries. Spark 2 G.1X workers for 500 rows is for architecture demonstration, not efficiency. Profile larger workloads and check query plans and skew before scaling.

**Cost Optimization** — Disabled schedule prevents unattended jobs; results retention and 1 GiB per-query scan cutoff bound some use. Glue's minimum billed duration/startup, four buckets, Athena data scans, S3 requests/storage, EventBridge, metrics and logs still cost money. The Athena cutoff does **not** cap number of queries or monthly spend; set AWS Budgets externally.

**Sustainability** — Small bounded sample and expiration limit stored data. A Spark startup for 500 rows is disproportionate; consider Lambda or Athena CTAS for a real tiny workload, or batch many datasets per run. No environmental impact was measured.

## Illustrative cost note (not a bill)

For a *hypothetical* one-off dev experiment with one bounded sample, one 2-worker Glue G.1X job, a handful of Athena queries scanning under 1 GiB each, <1 GB across four buckets, one alarm and low log volume, plan a **single-digit USD** starting budget, plus potential bootstrap storage. This is **not a quote**: Glue job startup/minimum billing, DPU rate, region, retries, query count, data growth, CloudWatch logs and account free-tier eligibility can change costs substantially. A weekly schedule multiplies Glue job charges; set an account budget and check [AWS Pricing Calculator](https://calculator.aws/) for your region before enabling it.

## Verified deployment

On 2026-12-03, `DataLakeQuality-dev` was deployed to a sandbox AWS account in `eu-west-2` (CDK deploy took about 92 seconds). The dev stack is destroyed after testing, so no live resources are hosted.

- **Clean run:** 500 real rows from the public Chicago taxi trips dataset, bounded to a six-hour window on 2023-01-01; 500 processed, 500 accepted, 0 invalid, 0 duplicates.
- **Bad-data test:** A second file added 5 deliberately planted rows (negative fare, missing trip ID, 99999 miles, invalid timestamp, exact duplicate trip ID). The final run had 505 processed, 500 accepted, 4 invalid, 1 duplicate and 5 rejected (0.99%). Two earlier runs had 504 processed, 500 accepted, 3 invalid and 1 duplicate because the planted file had no header and Spark consumed its first row as a header; adding the header gave the expected 505/500/4/1.
- **Glue and Athena:** Glue job runtime was about 90 seconds for this small sample. An Athena workgroup with a scan cap returned 500 trips for 2023 with average fare 15.98; the `quality_reports` query lists the run history (4 runs).
- **Tests:** 4 CDK assertion tests and 18 Python tests pass.

What deployment revealed and what was fixed in the repo:

- Glue could not import its helper module because the library was uploaded as a hash-named single file; it is now shipped as a zip.
- A rerun failed with S3 AccessDenied on the `trips_$folder$` marker object; a tightly scoped delete permission fixed it.
- Athena partition projection had a `2010/01/01` range despite a `yyyy-MM-dd` format; the range was corrected. The original public-data download hung without a time filter, so ingest now uses a bounded time window.

**Not yet measured:** cost, performance at scale, prod stage or scheduled runs. These results are for a 500-row sample only; no alarm-firing claim is made.

## Caveats

- Further Glue/Athena compatibility, Athena projection boundaries, CSV corruption, event delivery and permissions need broader integration testing; no Spark runtime test was run locally.
- `prod` retains buckets but still expires objects on lifecycle deadlines (90/365/30/7 days). Review retention and data protection policy before using real personal information. An external public data API can rate-limit, change its schema, or time out.
- Rejected Parquet and summaries are not partitioned; for larger workloads add partitions or proper small-file compaction. `quality_reports` is append-only until the curated bucket's 365-day lifecycle expires objects.
