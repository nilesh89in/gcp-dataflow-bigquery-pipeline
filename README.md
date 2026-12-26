# Retail transaction ingestion

A Java and Apache Beam streaming pipeline for ingesting retail transactions
on Google Cloud. It reads JSON messages from Pub/Sub, maps them to a BigQuery
fact table, and stores invalid messages and reported row-write failures in
Cloud Storage. The project is under active development; requirements and
production readiness are still being evaluated.

## Architecture

```text
Pub/Sub topic -> subscription -> Dataflow / Apache Beam -> BigQuery fact table
                                       |
                                       +-> Cloud Storage failure backups
```

Each message represents a transaction. The processor checks UTF-8, JSON, and
the types and values it maps; it does not enforce the complete JSON Schema.
It maps transaction details, totals, items, and discounts to an existing
BigQuery table. `TransactionDateTime.dateTime` must be UTC and is stored as a
BigQuery TIMESTAMP; `originalOffset` is stored separately without adjusting the
timestamp. Monetary values are rounded to two decimal places using HALF_EVEN.

BigQuery writes use the Storage Write API in **at-least-once** mode, so
duplicates are possible. Invalid messages and reported failed fact rows are
written as individual backup objects containing the original message in
base64 and failure metadata. Backup objects and BigQuery rows may contain
sensitive data and require appropriate access and retention controls.
Persistent backup-write failures are retried and can stall processing.

## Project contents

- [ret-trans-processor/](./ret-trans-processor/): streaming application,
  tests, Flex Template assets, and detailed operating instructions.
- [pipeline/](./pipeline/): Terraform and Cloud Build configuration.
- [bootstrap/](./bootstrap/): draft one-time GCP bootstrap script.
- [Transaction_schema.json](./Transaction_schema.json) and
  [1_transaction.json](./1_transaction.json): input references, not a complete
  business contract.
- [Module-overview.md](./Module-overview.md): requirements and open questions.
- [dataflow-app/](./dataflow-app/): earlier non-deployable Beam scaffold.

## Build and test locally

Install Java 21 and Maven, then run from the workspace root:

```sh
mvn -f ret-trans-processor/pom.xml clean verify
```

The build produces a shaded JAR for the Dataflow Flex Template. See the
[processor README](./ret-trans-processor/README.md) for runtime behavior and
deployment prerequisites.

## Provision and deploy

Terraform provisioning and service deployment run through
[Cloud Build](./pipeline/cloudbuild.yaml). Review the Terraform plan before a
separate apply; deployment builds and tests the application, pushes its
container, creates a Flex Template, and launches a private-IP Dataflow job.
Follow the [infrastructure instructions](./Module-overview.md) and
[deployment instructions](./ret-trans-processor/README.md) after confirming
the target resources, identities, permissions, quotas, and table schema.

Deployment launches a new job; it does not replace an existing job. Agree on
the replacement strategy before deploying to a subscription already in use.
A successful Cloud Build does not by itself prove that the job is processing.

## Dev verification and synthetic messages

In the dev environment, a streaming job was deployed to `us-central1`. Ten
valid synthetic messages were published; their BigQuery insertion has not
been verified. Three invalid synthetic messages were published and their
original contents were verified in Cloud Storage backups. These observations
do not establish throughput, recovery, or production readiness.

To preview synthetic messages locally in PowerShell:

```powershell
.\ret-trans-processor\publish-synthetic-transactions.ps1 -Count 5
```

Preview does not publish. See the
[publishing instructions](./ret-trans-processor/README.md#publish-synthetic-transactions)
before sending messages: publishing affects real subscriptions and may insert
test rows into BigQuery, even when training mode is set.

## Current limitations

- The pipeline handles uncompressed JSON only; compression and payload-size
  boundaries are not implemented.
- Deduplication, corrections, version handling, organization routing, and
  recovery/replay procedures are not implemented.
- The fact table and backup bucket must already exist. Not every
  connector-level failure is guaranteed to reach the failed-row output.
- High-volume performance, quotas, cost, subnet capacity, retention, and
  failure recovery require further validation.
