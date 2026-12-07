#!/usr/bin/env bash
set -euo pipefail

workflow_id="${1:-policy-1795786595_subflow_payment_policy_workflow}"
base_url="${PUSH_BASE_URL:-http://localhost:5654}"

if (( $# != 0 && $# != 2 )); then
    printf 'Использование: %s [payment-workflow-id payment.json]\n' "$0" >&2
    exit 2
fi

if (( $# == 2 )); then
    payment="$(< "$2")"
else
    payment="$(cat <<'JSON'
{
  "status": "ALLOCATED",
  "id": "27b9c3a0-873c-3064-834a-2a9d744ad822",
  "correlationId": "a5c3a31f-94bf-471a-9c47-662c7b34a93c",
  "payload": {
    "amount": "7456.6",
    "currency": "RUB",
    "obligation": {
      "amount": "7456.6",
      "currency": "RUB",
      "payments": [
        {
          "amount": "7456.6",
          "paymentId": "27b9c3a0-873c-3064-834a-2a9d744ad822"
        }
      ],
      "policyId": "01a162e4-43fa-70c4-9dec-7277f39400b1",
      "allocated": "7456.6",
      "remaining": "0.0",
      "overpayment": "0.0"
    },
    "obligationId": "a5c3a31f-94bf-471a-9c47-662c7b34a93c",
    "obligationStatus": "SETTLED",
    "externalPaymentId": "a5ff7048-050a-432f-b458-1cacf145a956"
  }
}
JSON
)"
fi

encoded_id="$(jq -rn --arg id "$workflow_id" '$id | @uri')"
body="$(jq -ce '
  select(type == "object" and (.id | type == "string") and (.payload.obligationId | type == "string"))
  | {signal_name: "payment_received", payload: .}
' <<< "$payment")"

response="$(curl -fsS -X POST "${base_url%/}/proc/$encoded_id/push" \
    -H 'Content-Type: application/json' --data-binary "$body")"
printf '%s\n' "$response"
jq -e '.status == "success"' <<< "$response" > /dev/null
