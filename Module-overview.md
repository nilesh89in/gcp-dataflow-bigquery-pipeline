# Transaction ingestion project reference

## Status

Requirements are being gathered. This document records current information; it
is not an implementation plan. The new repository does not yet exist.

## Intended flow

A third party publishes JSON transactions to Pub/Sub. A Java Apache Beam
streaming Dataflow pipeline validates and enriches them and writes transaction,
sales, and item fact data to BigQuery. Terraform manages GCP resources and
permissions from a dedicated pipeline folder through one Cloud Build
configuration; Terraform provisions the required project APIs, VPC, and
resources. Service deployment also runs through Cloud Build. Environments,
projects, and regions should be configurable through Terraform.

## Platform infrastructure (confirmed)

- Provision a VPC with a private subnet in the Mumbai region (`asia-south1`).
  Use the requested `/28` range (16 total addresses, 12 usable): `10.0.0.0/28`.
  Enable Private Google Access and do not provide public access.
- Provision a Pub/Sub topic and pull subscription with default settings.
  Configure the topic and subscription names through Terraform.
- Provision a separate Cloud Storage bucket for Dataflow temporary files in
  the configured region. Its globally unique name defaults to
  `PROJECT_ID-dataflow-temp` and is configurable. Uniform bucket-level access
  and public access prevention are enabled. Use regional Standard storage for
  frequently accessed or short-lived data, and disable soft delete to avoid
  retaining deleted temporary objects; newly deleted objects cannot be
  recovered through soft delete.
- Terraform, run by the single Cloud Build configuration, manages these
  resources and enables the required APIs.

The user will create the GCP project beforehand and pass its ID to Terraform.
The intended region is Mumbai. The user can run a one-time bootstrap script in
Cloud Shell using `gcloud`. The user prefers the default Cloud Build service
account if it works, with a dedicated account as a fallback. Bootstrap should
grant state-bucket access only; additional project-level permissions will be
decided later. Assume the user is the project owner. The user will manually
trigger the Terraform Cloud Build. The user wants separate plan and apply runs,
with review of the saved plan before apply. The Terraform state bucket name
will be supplied as input. This is a learning project and does not require
separate environments.

Each message represents a complete transaction. Organization determines the
destination BigQuery dataset; datasets are provisioned in advance, and the
pipeline consults a master table, potentially using side inputs, to identify
supported organizations. Invalid messages go to a BigQuery dead-letter table
with the exact error message.

Transactions have an ID and a version to distinguish newer and older versions.
The behavior for duplicates, corrections, and out-of-order versions remains
undecided. Financial amounts should be rounded to two decimal places; exact
sales, discount, tax, and rounding rules remain to be agreed.

The stated traffic estimate is 600 messages per second, with peaks of 3,000
per second lasting one to four hours per day. Payloads are approximately 1 MB
or larger. Payloads greater than 10 MB should be compressed, identified by a
Pub/Sub attribute; the compression format and size boundaries need clarification.

## Supplied references

- [Transaction_schema.json](./Transaction_schema.json): JSON Schema, draft
  2020-12.
- [1_transaction.json](./1_transaction.json): sample transaction.
- [bootstrap-gcp.sh](./bootstrap/bootstrap-gcp.sh): draft one-time Cloud Shell
  bootstrap.

Run the bootstrap with `bash bootstrap/bootstrap-gcp.sh PROJECT_ID STATE_BUCKET_NAME`
after reviewing it. It enables the Cloud Build, IAM, and Cloud Storage APIs
needed for bootstrap, creates a versioned Mumbai state bucket, and grants the
selected build account access to that bucket. If Cloud Build reports no
default account, bootstrap creates a dedicated account. Command failures stop
the script; it does not automatically retry or reuse a bucket after a partial
run. The build account's ability to enable project APIs and manage GCP
resources has not been verified.

The Terraform configuration and a single Cloud Build configuration are in
`pipeline/`. From the project root, submit a plan with:

```sh
gcloud builds submit --config=pipeline/cloudbuild.yaml \
  --substitutions=_ACTION=plan,_TF_STATE_BUCKET=STATE_BUCKET_NAME .
```

Download the saved plan using its Cloud Build ID and inspect it before applying:

```sh
gcloud storage cp gs://STATE_BUCKET_NAME/terraform-plans/PLAN_BUILD_ID/tfplan pipeline/tfplan
terraform -chdir=pipeline show -no-color tfplan
```

Then submit an apply build with the same configuration values and plan build ID:

```sh
gcloud builds submit --config=pipeline/cloudbuild.yaml \
  --substitutions=_ACTION=apply,_TF_STATE_BUCKET=STATE_BUCKET_NAME,_PLAN_BUILD_ID=PLAN_BUILD_ID .
```

The build account needs permission to enable APIs, manage the VPC and Pub/Sub
resources and Cloud Storage buckets, and access the state bucket. Set
`_DATAFLOW_TEMP_BUCKET_NAME` in the plan build substitutions to override the
default if the name is already taken or another name is needed. The apply
build uses the bucket name recorded in the reviewed plan. Terraform outputs the
bucket URL as `dataflow_temp_bucket_url`; use a path under that URL for the
Dataflow temporary location. The Dataflow worker identity will need appropriate
bucket access; that identity and its permissions have not yet been configured.
No automatic object deletion policy is configured.
Regional Standard storage has no minimum storage duration or retrieval fee;
actual cost also depends on stored volume, operations, and network usage.
Disabling soft delete does not immediately remove objects already soft-deleted
under a previous policy. Keep the bucket in the Dataflow region to avoid
unnecessary cross-region transfer costs.

The supplied schema does not declare required fields. Neither reference
currently contains organization, transaction date, cashier, item tax, or a
clearly identified transaction version. The sample uses a non-GUID `id`, and
`modelVersion` is not yet confirmed to be the transaction version. These
differences need clarification rather than assumptions.

## Open requirements

- Organization master-table structure and refresh frequency; handling of
  unknown or disabled organizations.
- Transaction versioning, duplicates, corrections, and late arrivals.
- Exact financial formulas, rounding mode, currency, and return behavior.
- Compression format and attribute, and behavior for payloads exceeding
  Pub/Sub limits.
- Fact-table schemas, BigQuery write semantics, and dead-letter retry handling.
- Operational targets, security, access, and retention.
- Dataflow worker identity and temporary-bucket permissions, and a safe
  cleanup policy for temporary objects.
- Project-level permissions for the Cloud Build account, including API
  enablement, VPC and Pub/Sub administration, and state-bucket access.
- How the one-time bootstrap creates Cloud Build prerequisites and Terraform
  state, and the build account and its required permissions.
- The exact layout of the pipeline folder, including whether it will also
  contain the Dataflow application source alongside Terraform IaC.
