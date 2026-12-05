#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 2 || -z "$1" || -z "$2" ]]; then
  echo "Usage: bash bootstrap-gcp.sh PROJECT_ID GLOBALLY_UNIQUE_STATE_BUCKET" >&2
  exit 2
fi

project_id="$1"
bucket_name="$2"
region="asia-south1"

gcloud projects describe "$project_id" --format='value(projectId)' >/dev/null
gcloud services enable cloudbuild.googleapis.com iam.googleapis.com \
  storage.googleapis.com --project="$project_id"

default_account="$(gcloud builds get-default-service-account \
  --project="$project_id" --region="$region" \
  --format='value(serviceAccountEmail)')"

if [[ -n "$default_account" ]]; then
  build_account="${default_account##*/}"
else
  build_account="terraform-cloud-build@${project_id}.iam.gserviceaccount.com"
  gcloud iam service-accounts create terraform-cloud-build \
    --project="$project_id" --display-name="Terraform Cloud Build"
  gcloud projects add-iam-policy-binding "$project_id" \
    --member="serviceAccount:${build_account}" --role="roles/logging.logWriter"
  echo "Created a dedicated build account; specify it in the Cloud Build configuration."
fi

gcloud storage buckets create "gs://${bucket_name}" \
  --project="$project_id" --location="$region" \
  --uniform-bucket-level-access --public-access-prevention
gcloud storage buckets update "gs://${bucket_name}" --versioning
gcloud storage buckets add-iam-policy-binding "gs://${bucket_name}" \
  --member="serviceAccount:${build_account}" --role="roles/storage.objectAdmin"

printf '\nState bucket: gs://%s\nBuild service account: %s\n' \
  "$bucket_name" "$build_account"
echo "Bootstrap created state-bucket access only; project resource and IAM permissions remain to be decided."
echo "Cloud Build configuration and reviewed plan/apply flow are not yet implemented."
