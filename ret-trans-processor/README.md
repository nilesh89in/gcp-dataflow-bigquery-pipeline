# Retail transaction processor

This Java 21 / Beam streaming processor reads one transaction per Pub/Sub
message and appends mapped rows to an existing BigQuery fact table. It uses
the Storage Write API's at-least-once mode: duplicates are possible, and
neither transaction versioning nor deduplication is implemented.

The mapping is based on the supplied transaction schema and the confirmed
reduced fact-table design, not a copy of the reference application's schema.
See [Fact_Transactions.json](./src/main/resources/Fact_Transactions.json).
`id` maps to `TransactionId`, `transactionNumber` to `TicketNumber`, and
`modelVersion` to `ModelVersion` (not `TransactionVersion`). Nested totals,
items and discounts are mapped; monetary amounts use two decimal places and
HALF_EVEN rounding. Quantities are not rounded. `TransactionDateTime.dateTime`
must be UTC (`Z` or `+00:00`) and maps to the BigQuery `TransactionDateTime`
TIMESTAMP; `originalOffset` is stored unchanged as `TransactionOffset` and is
not applied again. The fields are optional. Invalid timestamps and fractional
seconds that cannot be represented exactly at BigQuery's microsecond
precision are sent to backup; up to three additional trailing zeroes are
accepted. `OriginalMessage` retains the
input JSON, and `ProcessingDateTime` is the processing time, which can change
on retry. No field is made required based on the sample. Amounts outside the
BigQuery NUMERIC range and quantities that cannot be represented exactly with
29 integer and 9 fractional digits are sent to backup.

Malformed input and fact rows reported as failed by BigQuery are written as
individual JSON objects under the configured Cloud Storage backup location.
The default `gs://backup-ret-trans/` must exist if used; the dev deployment
uses `gs://horizon_ly185009/ret-trans-processor/backup/`.
Each object has `message` (base64-encoded original bytes), `encoding`,
`dateTime`, and `errorReason`. Decode `message` as base64 to recover the
original bytes. The reason for a fact-write failure comes from BigQuery and
may contain sensitive information; protect the entire object. Failure logs
do not include messages or error details. A storage error is propagated to
Dataflow for retry; persistent errors can stall the job. At-least-once
processing can produce duplicate backup objects. Stopping or losing a job
while retries are pending is not a guarantee of durable backup.

The 15-second fixed windows use Pub/Sub publish timestamps and default Beam
trigger and zero allowed lateness. There are no aggregations or event-time
business calculations. The duration is configurable. Backup writes are
per-record and do not wait for window completion.

## Validate

With Maven and Java 21:

```sh
mvn -f ret-trans-processor/pom.xml clean verify
```

The shaded JAR is built in `target/`. Beam 2.78.0 is shared by the core,
Google Cloud I/O and Dataflow runner dependencies; the Cloud Storage client
version is aligned with the runner's resolved dependency. DirectRunner is
test-only. Hamcrest is included at runtime because Beam's pipeline-options
registration references it. Cloud Build smoke-tests the packaged JAR before
building the image. Flex Template metadata and the pinned Java 21 launcher image are
in [metadata.json](./metadata.json) and [Dockerfile](./Dockerfile).

## Cloud prerequisites and deployment

**Do not deploy yet:** reconcile the existing fact table with the proposed
schema and verify the backup bucket, identity, quota, and size behavior first.
The application uses `CREATE_NEVER` and will not create or alter the table.
The existing table must contain the nullable `TransactionDateTime` TIMESTAMP
and `TransactionOffset` STRING columns before this version is deployed.
The existing bucket and its retention policy are not managed by this project.
Confirm uniform access, public access prevention, encryption, access controls
and retention with the bucket owner before storing transaction data.

Terraform enables the required project APIs via
[pipeline/cloudbuild.yaml](../pipeline/cloudbuild.yaml). Review and apply its
plan separately as described in [Module-overview.md](../Module-overview.md).
The image repository, the existing fact dataset/table, and the backup bucket
must already exist. The build identity needs Artifact Registry write access,
Dataflow launch permissions, permission to act as the worker service account,
and access to template/staging storage. The worker identity needs Dataflow
worker permissions, Pub/Sub subscriber access, BigQuery table write and
Storage Write API permissions, read/write access to the staging bucket, and
object-creation permission on the backup bucket. Grant only the appropriate
scoped permissions; these identities and grants are not provisioned here.

After review, use Cloud Build for service deployment:

```sh
gcloud builds submit --config=pipeline/cloudbuild.yaml \
  --ignore-file=DEPLOY_IGNORE_FILE \
  --substitutions=_ACTION=deploy,_DATAFLOW_IMAGE=IMAGE_URI,_DATAFLOW_TEMPLATE=gs://TEMPLATE_BUCKET/ret-trans.json,_WORKER_SERVICE_ACCOUNT=WORKER_EMAIL,_DATAFLOW_TEMP_LOCATION=gs://TEMP_BUCKET/dataflow .
```

`DEPLOY_IGNORE_FILE` must exclude unrelated workspace files and build outputs
while including the `pipeline` directory and the application source. Inspect
the upload file list before submitting; the workspace is not a Git repository.
`IMAGE_URI` is an Artifact Registry image including a tag. Supply the existing
dataset, subscription, region and subnet through `_BIGQUERY_DATASET_ID`,
`_PUBSUB_SUBSCRIPTION_NAME`, `_REGION`, and `_SUBNET_NAME` if they differ from
the configuration defaults. To select a different fact table, set
`_FACT_TABLE` to `PROJECT:DATASET.TABLE`; otherwise the existing default table
name is used. `_BACKUP_LOCATION` defaults to
`gs://backup-ret-trans/`; `_WINDOW_SECONDS` defaults to 15. Use a unique
template path and image tag for each release to avoid overwriting them.
The build verifies the project, builds and pushes the image, creates the
template specification, and launches a private-IP job.
It launches a new job rather than replacing an existing one; agree on a
replacement strategy before reusing a subscription. A successful build does
not confirm that the job is running or processing messages. The verified dev
substitutions and post-deployment checks are documented in the
[transaction ingestion skill](../.github/skills/transaction-ingestion-context/SKILL.md).

## Publish synthetic transactions

From the workspace root in PowerShell, preview five synthetic JSON messages:

```powershell
.\ret-trans-processor\publish-synthetic-transactions.ps1
```

To publish to `projects/com-centralreports-cug01-dev/topics/ly185009`:

```powershell
.\ret-trans-processor\publish-synthetic-transactions.ps1 -Count 5 -Publish
```

The script uses the active `gcloud` account, which needs Pub/Sub publisher
permission on the topic. `Count` defaults to 5 and accepts 1 through 100.
Messages use unique synthetic IDs and training mode; they can still be written
to BigQuery, because the processor does not filter training transactions.
Confirm the intended subscription is attached to this topic before publishing.
Publishing sends real messages to every attached subscription and may incur
costs. A failed request can have an unknown outcome; retrying the script can
create additional rows. Preview does not authenticate or publish.

## Operational limits

- Compression attributes and decompression are not implemented; only
  uncompressed JSON is supported. Input-size boundaries remain unconfirmed.
- BigQuery request limits can be reached by large rows, especially because the
  original JSON is included alongside mapped fields. Request-level failures,
  oversized records, and backup recovery need a cloud integration test;
  not every connector-level failure is guaranteed to reach the failed-row
  output.
- One Cloud Storage object is created per failed message. Sustained failure
  rates can create high request volume, latency and cost; load-test and
  monitor the bucket and the `invalid_transactions`, `failed_fact_writes`
  and `failed_backup_writes` metrics. Alert on those metrics, Dataflow
  failures and Pub/Sub backlog.
- The estimated 600 messages/second at roughly 1 MB each, with 3,000/second
  peaks, requires explicit quota, cost, network, subnet capacity and
  performance validation. No throughput guarantee has been established.
- Organization routing, schema evolution, tax/discount calculations,
  correction handling, and replay procedures are not implemented.
