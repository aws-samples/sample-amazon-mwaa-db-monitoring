#!/usr/bin/env bash
#
# Deploy a disposable MWAA environment for testing the dashboard.
#
# Usage:
#   ./deploy.sh [environment-name] [region] [stack-name]
#
set -euo pipefail

ENV_NAME="${1:-mwaa-test}"
REGION="${2:-${AWS_REGION:-us-east-1}}"
STACK_NAME="${3:-${ENV_NAME}-setup}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TEMPLATE="${SCRIPT_DIR}/mwaa-test-environment.yaml"

echo "Deploying MWAA test environment '${ENV_NAME}' in region '${REGION}' (stack: ${STACK_NAME})..."
echo "This typically takes 20-30 minutes."

aws cloudformation deploy \
  --region "${REGION}" \
  --template-file "${TEMPLATE}" \
  --stack-name "${STACK_NAME}" \
  --capabilities CAPABILITY_NAMED_IAM \
  --parameter-overrides EnvironmentName="${ENV_NAME}" \
  --no-fail-on-empty-changeset

aws cloudformation describe-stacks \
  --region "${REGION}" \
  --stack-name "${STACK_NAME}" \
  --query 'Stacks[0].Outputs' \
  --output table

echo
echo "Done. Next steps:"
echo "  1. Upload DAGs:    cd ../simulation && ./upload_dags.sh <DagsBucketName>"
echo "  2. Deploy monitoring: cd ../monitoring && ./deploy.sh ${ENV_NAME} <email> ${REGION}"
