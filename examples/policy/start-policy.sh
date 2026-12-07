#!/bin/sh
set -eu

PROJECT_ROOT="$(CDPATH= cd -P "$(dirname "$0")/../.." && pwd)"
JAR="$PROJECT_ROOT/worker/build/libs/worker-0.1.0.jar"
RELEASE="$PROJECT_ROOT/build/policy-services/create.yaml"

for file in "$JAR" "$RELEASE"; do
    if [ ! -r "$file" ]; then
        printf 'Не найден файл %s\n' "$file" >&2
        exit 1
    fi
done

RUN_DIR="$(mktemp -d)"
WORKFLOW_ID="policy-$(date +%s)"
PAYMENT_WORKFLOW_ID="${WORKFLOW_ID}_subflow_payment_policy_workflow"

cat > "$RUN_DIR/context.json" <<'JSON'
{
  "policy_id": "01a162e4-43e1-70aa-9559-0b69113d78b7",
  "draft_id": "01a162e4-43e1-70aa-9559-0b69113d78b7"
}
JSON

java -jar "$JAR" start "$RELEASE" "$WORKFLOW_ID" "$RUN_DIR/context.json"

printf 'RUN_DIR=%s\nWORKFLOW_ID=%s\nPAYMENT_WORKFLOW_ID=%s\n' \
    "$RUN_DIR" "$WORKFLOW_ID" "$PAYMENT_WORKFLOW_ID" >&2
