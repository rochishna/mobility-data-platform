#!/usr/bin/env bash
# Delete everything infra/setup.sh created, including ALL data in the bucket. Asks before deleting.
# Usage: BUCKET=... REGION=us-east-1 bash infra/teardown.sh
set -euo pipefail
: "${BUCKET:?set BUCKET}"
REGION="${REGION:-us-east-1}"; NAME="${NAME:-mobility}"; export AWS_DEFAULT_REGION="$REGION"

read -r -p "Permanently delete s3://$BUCKET, Redshift namespace '$NAME' and its data, the EMR app, Glue db and roles? Type yes: " ok
[ "$ok" = "yes" ] || { echo "Nothing deleted."; exit 1; }

aws redshift-serverless delete-workgroup --workgroup-name "$NAME" >/dev/null 2>&1 || true
echo "waiting for the workgroup to go away..."
while aws redshift-serverless get-workgroup --workgroup-name "$NAME" >/dev/null 2>&1; do sleep 10; done
aws redshift-serverless delete-namespace --namespace-name "$NAME" >/dev/null 2>&1 || true

APP_ID=$(aws emr-serverless list-applications --query "applications[?name=='$NAME' && state!='TERMINATED'].id | [0]" --output text)
if [ "$APP_ID" != "None" ] && [ -n "$APP_ID" ]; then
  aws emr-serverless stop-application --application-id "$APP_ID" >/dev/null 2>&1 || true
  sleep 20
  aws emr-serverless delete-application --application-id "$APP_ID" || true
fi

aws glue delete-database --name "$NAME" >/dev/null 2>&1 || true
for role in "$NAME-emr-job:access" "$NAME-redshift-s3:read-warehouse"; do
  aws iam delete-role-policy --role-name "${role%%:*}" --policy-name "${role##*:}" >/dev/null 2>&1 || true
  aws iam delete-role --role-name "${role%%:*}" >/dev/null 2>&1 || true
done
aws s3 rb "s3://$BUCKET" --force
echo "All mobility resources deleted."
