---
name: transaction-ingestion-context
description: Use the transaction references and verified Cloud Build deployment procedure for the GCP transaction ingestion project.
---

# Transaction ingestion context

Read [Module-overview.md](../../../Module-overview.md), then consult
[Transaction_schema.json](../../../Transaction_schema.json) and
[1_transaction.json](../../../1_transaction.json) for the relevant fields.

Distinguish confirmed requirements from unresolved questions. Do not infer
required fields, financial formulas, transaction-version behavior, or tenant
routing rules from the sample alone. Ask the user when a decision is needed.
Suggest appropriate design and operational best practices with explicit
trade-offs. Do not plan until the user says the project is ready.

## Dataflow deployment

Deploy the processor only through
[Cloud Build](../../../pipeline/cloudbuild.yaml); provision infrastructure
separately through its reviewed Terraform plan and apply actions. The build's
shared defaults are not the dev configuration. Check the
[processor prerequisites](../../../ret-trans-processor/README.md) and obtain
approval for the target environment before submitting.

1. Verify the existing BigQuery schema, the subscription, subnet, bucket
   policies, quotas, and build and worker permissions. Backup-bucket writes
   have not yet been verified end to end. Avoid exposing transaction data.
2. Check for an existing job on the subscription and agree on a deployment and
   replacement strategy. A deploy launches a new job; it does not stop or
   replace an existing one. Concurrent jobs share subscription messages.
3. Prepare and inspect a source ignore file that excludes unrelated files,
   secrets, local build outputs, and Terraform state/providers, while including
   `pipeline/cloudbuild.yaml`, the processor source, Maven configuration,
   Dockerfile, and template metadata. Never upload the sample transaction
   unless explicitly needed and approved.
4. From the workspace root, submit the build with unique image and template
   paths. The following PowerShell example uses the previously approved dev
   resources; replace the ignore-file placeholder and review all values:

   ```powershell
   $ignore = 'C:\path\to\reviewed-deploy.ignore'
   $release = Get-Date -Format 'yyyyMMdd-HHmmss'
   $substitutions = @(
     '_ACTION=deploy'
     '_REGION=us-central1'
     '_SUBNET_NAME=horizon-subnet'
     '_PUBSUB_SUBSCRIPTION_NAME=ly185009-elt-trans'
     '_FACT_TABLE=com-centralreports-cug01-dev:elt_trans.Fact_Transactions'
     '_WORKER_SERVICE_ACCOUNT=222584344535-compute@developer.gserviceaccount.com'
     '_DATAFLOW_TEMP_LOCATION=gs://horizon_ly185009/ret-trans-processor/dataflow-temp/'
     '_BACKUP_LOCATION=gs://horizon_ly185009/ret-trans-processor/backup/'
     "_DATAFLOW_IMAGE=us-central1-docker.pkg.dev/com-centralreports-cug01-dev/insight-pipeline/ret-trans-processor:dev-$release"
     "_DATAFLOW_TEMPLATE=gs://horizon_ly185009/ret-trans-processor/templates/template-$release.json"
   ) -join ','
   gcloud builds submit . --project=com-centralreports-cug01-dev `
     --region=us-central1 --config=pipeline\cloudbuild.yaml `
     --ignore-file=$ignore --substitutions=$substitutions
   ```

5. The build verifies and smoke-tests the shaded JAR, builds and pushes the
   image, creates the Flex Template, and requests a private-IP Dataflow job.
   A successful build alone does not prove that the job started: check the
   job state and worker logs. Verify processing and backup writes separately
   with an authorized end-to-end test; do not publish test messages without
   approval. The previous dev launch ran, but those tests remain unverified.

## Learnings

- Beam's pipeline-options registration needs Hamcrest at runtime. Keep the
  packaged-JAR startup smoke test in Cloud Build: unit tests alone did not
  catch the missing dependency that caused the first dev launcher to fail.
- The approved dev bucket is in US East while Dataflow and BigQuery are in
  US Central, so cross-region traffic may incur latency and cost. The
  `/28` subnet has only 12 usable addresses; validate capacity before scaling.
