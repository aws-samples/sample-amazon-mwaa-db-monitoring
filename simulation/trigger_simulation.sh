#!/usr/bin/env bash
#
# Trigger a simulation DAG in an MWAA environment via the Airflow CLI token.
#
# Usage:
#   ./trigger_simulation.sh <mwaa-environment-name> <scenario> [region]
#
# scenario = baseline | memory_pressure | scheduler_pressure
#
set -euo pipefail

if [[ $# -lt 2 ]]; then
  echo "Usage: $0 <mwaa-environment-name> <scenario> [region]" >&2
  echo "  scenario: baseline | memory_pressure | scheduler_pressure" >&2
  exit 1
fi

ENV_NAME="$1"
SCENARIO="$2"
REGION="${3:-${AWS_REGION:-us-east-1}}"

case "${SCENARIO}" in
  baseline)            DAG_ID="mwaa_baseline_etl" ; CONF='{}' ;;
  memory_pressure)     DAG_ID="mwaa_connection_storm" ; CONF='{"force_run": true}' ;;
  scheduler_pressure)  DAG_ID="mwaa_scheduler_pressure" ; CONF='{}' ;;
  *)
    echo "Unknown scenario: ${SCENARIO}" >&2
    exit 1
    ;;
esac

echo "Requesting MWAA CLI token for environment '${ENV_NAME}'..."
TOKEN_JSON="$(aws mwaa create-cli-token --name "${ENV_NAME}" --region "${REGION}")"
CLI_TOKEN="$(echo "${TOKEN_JSON}" | python3 -c "import sys, json; print(json.load(sys.stdin)['CliToken'])")"
WEBSERVER="$(echo "${TOKEN_JSON}" | python3 -c "import sys, json; print(json.load(sys.stdin)['WebServerHostname'])")"

echo "Triggering DAG '${DAG_ID}' with conf=${CONF}..."

# Compact the JSON so it can be passed as a single shell argument inside the
# MWAA CLI body. Without compaction, json.dumps re-emits a space after ':' and
# the unquoted conf is split by MWAA's shell-style command parser, which
# produces an empty/non-JSON response and a confusing JSONDecodeError below.
COMPACT_CONF="$(echo "${CONF}" | python3 -c 'import sys, json; print(json.dumps(json.loads(sys.stdin.read()), separators=(",", ":")))')"

if [[ "${COMPACT_CONF}" == "{}" ]]; then
  CLI_BODY="dags trigger ${DAG_ID}"
else
  # Single-quote the conf so MWAA treats the whole JSON object as one argument.
  CLI_BODY="dags trigger ${DAG_ID} --conf '${COMPACT_CONF}'"
fi

# MWAA pauses newly uploaded DAGs. A run triggered on a paused DAG stays queued,
# so unpause the DAG first. Unpausing an already active DAG does nothing.
curl -sS --request POST \
  "https://${WEBSERVER}/aws_mwaa/cli" \
  --header "Authorization: Bearer ${CLI_TOKEN}" \
  --header "Content-Type: text/plain" \
  --data-raw "dags unpause ${DAG_ID}" > /dev/null

RESULT="$(curl -sS --request POST \
  "https://${WEBSERVER}/aws_mwaa/cli" \
  --header "Authorization: Bearer ${CLI_TOKEN}" \
  --header "Content-Type: text/plain" \
  --data-raw "${CLI_BODY}")"

# Surface non-JSON responses (e.g. a private webserver unreachable from this
# host, or an auth/IAM problem) instead of dying with a JSONDecodeError.
if ! printf '%s' "${RESULT}" | python3 -c 'import sys, json; json.load(sys.stdin)' >/dev/null 2>&1; then
  echo "Unexpected response from MWAA (not JSON). Raw body:" >&2
  printf '%s\n' "${RESULT}" >&2
  exit 1
fi

STDOUT="$(printf '%s' "${RESULT}" | python3 -c "import sys, json, base64; d=json.load(sys.stdin); print(base64.b64decode(d.get('stdout','')).decode(errors='replace'))")"
STDERR="$(printf '%s' "${RESULT}" | python3 -c "import sys, json, base64; d=json.load(sys.stdin); print(base64.b64decode(d.get('stderr','')).decode(errors='replace'))")"

echo "--- stdout ---"
echo "${STDOUT}"
if [[ -n "${STDERR// }" ]]; then
  echo "--- stderr ---"
  echo "${STDERR}"
fi

echo
echo "Watch the CloudWatch dashboard to observe the impact."
