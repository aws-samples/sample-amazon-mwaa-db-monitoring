#!/usr/bin/env bash
#
# Deploy the MWAA database monitoring stack.
#
# Usage:
#   ./deploy.sh <mwaa-environment-name> <notification-email> [region] [stack-name]
#
set -euo pipefail

if [[ $# -lt 2 ]]; then
  echo "Usage: $0 <mwaa-environment-name> <notification-email> [region] [stack-name]" >&2
  exit 1
fi

ENV_NAME="$1"
EMAIL="$2"
REGION="${3:-${AWS_REGION:-us-east-1}}"
STACK_NAME="${4:-${ENV_NAME}-db-monitoring}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TEMPLATE="${SCRIPT_DIR}/mwaa-db-monitoring.yaml"

echo "Deploying stack '${STACK_NAME}' in region '${REGION}' for MWAA environment '${ENV_NAME}'..."

aws cloudformation deploy \
  --region "${REGION}" \
  --template-file "${TEMPLATE}" \
  --stack-name "${STACK_NAME}" \
  --parameter-overrides \
      EnvironmentName="${ENV_NAME}" \
      EnableSnsNotifications=true \
      NotificationEmail="${EMAIL}" \
  --no-fail-on-empty-changeset

aws cloudformation describe-stacks \
  --region "${REGION}" \
  --stack-name "${STACK_NAME}" \
  --query 'Stacks[0].Outputs' \
  --output table

echo
echo "Done. Confirm the SNS subscription email to start receiving alerts."
