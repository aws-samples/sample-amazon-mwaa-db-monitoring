#!/usr/bin/env bash
#
# Destroy the MWAA test environment.
#
# Deletes the setup stack, then empties and deletes the two S3 buckets the
# stack retains (DeletionPolicy: Retain): the DAGs bucket and the access-logs
# bucket. Both buckets are versioned, so emptying them removes every object
# version and delete marker, not only the current objects.
#
# This script doesn't delete the monitoring stack or the MWAA recommended
# alarms stack (MWAA-alarms-<environment-name>). Delete those separately.
#
# Usage:
#   ./destroy.sh [environment-name] [region] [stack-name]
#
set -euo pipefail

ENV_NAME="${1:-mwaa-test}"
REGION="${2:-${AWS_REGION:-us-east-1}}"
STACK_NAME="${3:-${ENV_NAME}-setup}"

BATCH_FILE="$(mktemp)"
trap 'rm -f "${BATCH_FILE}"' EXIT

stack_exists() {
  aws cloudformation describe-stacks \
    --region "${REGION}" \
    --stack-name "${STACK_NAME}" >/dev/null 2>&1
}

# Prints the physical name of a stack resource, or nothing if it isn't found.
stack_resource_name() {
  local name
  name="$(aws cloudformation describe-stack-resource \
    --region "${REGION}" \
    --stack-name "${STACK_NAME}" \
    --logical-resource-id "$1" \
    --query 'StackResourceDetail.PhysicalResourceId' \
    --output text 2>/dev/null || true)"
  if [[ "${name}" != "None" ]]; then
    echo "${name}"
  fi
}

bucket_exists() {
  aws s3api head-bucket --region "${REGION}" --bucket "$1" >/dev/null 2>&1
}

# Deletes every object version and delete marker in a bucket, 1,000 at a time.
#
# Each command's exit status is checked explicitly, because callers run this
# function in a context where `set -e` doesn't apply.
empty_bucket() {
  local bucket="$1" result
  while true; do
    if ! aws s3api list-object-versions \
      --region "${REGION}" \
      --bucket "${bucket}" \
      --no-paginate \
      --output json \
      --query '{Objects: [Versions, DeleteMarkers][].{Key: Key, VersionId: VersionId}, Quiet: `true`}' \
      > "${BATCH_FILE}"; then
      echo "Couldn't list object versions in ${bucket}." >&2
      return 1
    fi
    if ! grep -q '"Key"' "${BATCH_FILE}"; then
      return 0
    fi
    if ! result="$(aws s3api delete-objects \
      --region "${REGION}" \
      --bucket "${bucket}" \
      --delete "file://${BATCH_FILE}" \
      --output json)"; then
      echo "Couldn't delete objects from ${bucket}." >&2
      return 1
    fi
    if grep -q '"Errors"' <<< "${result}"; then
      echo "Failed to delete some objects from ${bucket}:" >&2
      echo "${result}" >&2
      return 1
    fi
  done
}

# Empties and deletes a bucket. Retries a few times in case of a transient
# network error, or S3 delivers a late server access log object while the
# bucket is being emptied.
delete_bucket() {
  local bucket="$1" attempt error
  if ! bucket_exists "${bucket}"; then
    echo "Bucket ${bucket} not found. Skipping."
    return 0
  fi
  for attempt in 1 2 3; do
    echo "Emptying bucket ${bucket} (all object versions and delete markers)..."
    if ! empty_bucket "${bucket}"; then
      echo "Couldn't empty bucket ${bucket} (attempt ${attempt} of 3)."
    elif error="$(aws s3api delete-bucket --region "${REGION}" --bucket "${bucket}" 2>&1)"; then
      echo "Deleted bucket ${bucket}."
      return 0
    else
      echo "Couldn't delete bucket ${bucket} (attempt ${attempt} of 3): ${error}"
    fi
    if [[ "${attempt}" -lt 3 ]]; then
      echo "Retrying in 15 seconds..."
      sleep 15
    fi
  done
  echo "Couldn't delete bucket ${bucket}. Empty and delete it in the Amazon S3 console." >&2
  return 1
}

# Look up the bucket names before the stack is deleted. If the stack is
# already gone (for example, a previous run stopped partway), fall back to
# the names the setup template gives the buckets.
DAGS_BUCKET="$(stack_resource_name DagsBucket)"
LOGS_BUCKET="$(stack_resource_name AccessLogsBucket)"
if [[ -z "${DAGS_BUCKET}" || -z "${LOGS_BUCKET}" ]]; then
  ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
  DAGS_BUCKET="${DAGS_BUCKET:-${ENV_NAME}-dags-${ACCOUNT_ID}-${REGION}}"
  LOGS_BUCKET="${LOGS_BUCKET:-${ENV_NAME}-access-logs-${ACCOUNT_ID}-${REGION}}"
fi

echo "This will permanently DELETE the following resources in region ${REGION}:"
if stack_exists; then
  echo "  - Stack ${STACK_NAME}, including the MWAA environment '${ENV_NAME}'"
else
  echo "  - (Stack ${STACK_NAME} not found. Skipping stack deletion.)"
fi
echo "  - S3 bucket ${DAGS_BUCKET} and all of its object versions"
echo "  - S3 bucket ${LOGS_BUCKET} and all of its object versions"
read -r -p "Type 'delete' to confirm: " CONFIRM
if [[ "${CONFIRM}" != "delete" ]]; then
  echo "Aborted."
  exit 1
fi

if stack_exists; then
  echo "Deleting stack ${STACK_NAME}. Deleting the MWAA environment can take 20 minutes or more..."
  aws cloudformation delete-stack --region "${REGION}" --stack-name "${STACK_NAME}"
  if ! aws cloudformation wait stack-delete-complete --region "${REGION}" --stack-name "${STACK_NAME}"; then
    echo "Stack ${STACK_NAME} wasn't deleted. Check the stack events in the CloudFormation console," >&2
    echo "fix the cause, and run this script again. The S3 buckets were not deleted." >&2
    exit 1
  fi
  echo "Deleted stack ${STACK_NAME}."
fi

# Delete the DAGs bucket first: it sends its server access logs to the
# access-logs bucket. Deleting the stack removed the access-logs bucket
# policy, so S3 can no longer deliver new logs to it.
STATUS=0
delete_bucket "${DAGS_BUCKET}" || STATUS=1
delete_bucket "${LOGS_BUCKET}" || STATUS=1

if [[ "${STATUS}" -eq 0 ]]; then
  echo "Done."
fi
exit "${STATUS}"
