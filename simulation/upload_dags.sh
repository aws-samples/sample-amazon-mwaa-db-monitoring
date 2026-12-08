#!/usr/bin/env bash
#
# Upload the simulation DAGs to the MWAA S3 bucket.
#
# Usage:
#   ./upload_dags.sh <dags-bucket-name> [region]
#
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <dags-bucket-name> [region]" >&2
  exit 1
fi

BUCKET="$1"
REGION="${2:-${AWS_REGION:-us-east-1}}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "Uploading DAGs from ${SCRIPT_DIR}/dags/ to s3://${BUCKET}/dags/ ..."

aws s3 sync "${SCRIPT_DIR}/dags/" "s3://${BUCKET}/dags/" \
  --region "${REGION}" \
  --exclude "__pycache__/*" \
  --exclude "*.pyc" \
  --delete

echo "Done. MWAA will detect the DAGs within 1-2 minutes."
