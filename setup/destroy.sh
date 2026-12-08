#!/usr/bin/env bash
#
# Destroy the MWAA test environment.
# The S3 bucket has DeletionPolicy: Retain, so it is emptied and deleted
# separately here.
#
# Usage:
#   ./destroy.sh [environment-name] [region] [stack-name]
#
set -euo pipefail

ENV_NAME="${1:-mwaa-test}"
REGION="${2:-${AWS_REGION:-us-east-1}}"
STACK_NAME="${3:-${ENV_NAME}-setup}"

echo "This will DELETE the MWAA environment '${ENV_NAME}' and associated resources."
echo "Stack: ${STACK_NAME}    Region: ${REGION}"
read -r -p "Type 'delete' to confirm: " CONFIRM
if [[ "${CONFIRM}" != "delete" ]]; then
  echo "Aborted."
  exit 1
fi

BUCKET="$(aws cloudformation describe-stacks \
  --region "${REGION}" \
  --stack-name "${STACK_NAME}" \
  --query "Stacks[0].Outputs[?OutputKey=='DagsBucketName'].OutputValue" \
  --output text 2>/dev/null || true)"

echo "Deleting stack ${STACK_NAME}..."
aws cloudformation delete-stack --region "${REGION}" --stack-name "${STACK_NAME}"
aws cloudformation wait stack-delete-complete --region "${REGION}" --stack-name "${STACK_NAME}" || true

if [[ -n "${BUCKET}" && "${BUCKET}" != "None" ]]; then
  echo "Emptying and deleting S3 bucket ${BUCKET}..."
  aws s3 rm "s3://${BUCKET}" --recursive --region "${REGION}" || true
  aws s3api delete-bucket --bucket "${BUCKET}" --region "${REGION}" || true
fi

echo "Done."
