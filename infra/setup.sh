#!/usr/bin/env bash
# Create the AWS resources for the mobility pipeline. Safe to rerun: existing resources are kept.
#
#   S3 bucket          lake/, warehouse/, code/, reviews/, reference/, logs/
#   Glue database      "mobility" (the Data Catalog doubles as the Spark/Hive metastore)
#   IAM roles          EMR Serverless job role (S3 + Glue), Redshift role (read S3)
#   EMR Serverless     Spark application, auto-stops when idle
#   Redshift Serverless namespace + workgroup at the 8 RPU minimum
#
# Prereqs: AWS CLI v2 signed in (aws configure / aws sso login). Run from the repo root (Git Bash or WSL on Windows).
# Usage:   BUCKET=mobility-<yourname>-<random> REGION=us-east-1 bash infra/setup.sh
set -euo pipefail

: "${BUCKET:?set BUCKET to a globally unique bucket name}"
REGION="${REGION:-us-east-1}"
NAME="${NAME:-mobility}"
export AWS_DEFAULT_REGION="$REGION"
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT

render() { sed -e "s/__BUCKET__/$BUCKET/g" -e "s/__ACCOUNT__/$ACCOUNT/g" -e "s/__REGION__/$REGION/g" "$here/$1" > "$tmp/$1"; echo "file://$tmp/$1"; }
exists() { "$@" >/dev/null 2>&1; }

echo "== S3 bucket s3://$BUCKET"
if ! exists aws s3api head-bucket --bucket "$BUCKET"; then
  if [ "$REGION" = "us-east-1" ]; then aws s3api create-bucket --bucket "$BUCKET" >/dev/null
  else aws s3api create-bucket --bucket "$BUCKET" --create-bucket-configuration LocationConstraint="$REGION" >/dev/null; fi
  aws s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration \
    BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
fi

echo "== Glue database $NAME"
exists aws glue get-database --name "$NAME" || aws glue create-database --database-input "Name=$NAME"

echo "== IAM roles"
if ! exists aws iam get-role --role-name "$NAME-emr-job"; then
  aws iam create-role --role-name "$NAME-emr-job" --assume-role-policy-document "$(render emr-trust.json)" >/dev/null
fi
aws iam put-role-policy --role-name "$NAME-emr-job" --policy-name access --policy-document "$(render emr-access.json)"
if ! exists aws iam get-role --role-name "$NAME-redshift-s3"; then
  aws iam create-role --role-name "$NAME-redshift-s3" --assume-role-policy-document "$(render redshift-trust.json)" >/dev/null
fi
aws iam put-role-policy --role-name "$NAME-redshift-s3" --policy-name read-warehouse --policy-document "$(render redshift-access.json)"
EMR_ROLE="arn:aws:iam::$ACCOUNT:role/$NAME-emr-job"
RS_ROLE="arn:aws:iam::$ACCOUNT:role/$NAME-redshift-s3"

echo "== EMR Serverless application"
APP_ID=$(aws emr-serverless list-applications --query "applications[?name=='$NAME' && state!='TERMINATED'].id | [0]" --output text)
if [ "$APP_ID" = "None" ] || [ -z "$APP_ID" ]; then
  APP_ID=$(aws emr-serverless create-application --name "$NAME" --type SPARK --release-label emr-7.5.0 \
    --auto-stop-configuration enabled=true,idleTimeoutMinutes=5 \
    --maximum-capacity cpu=16vCPU,memory=64GB --query applicationId --output text)
fi

echo "== Redshift Serverless"
exists aws redshift-serverless get-namespace --namespace-name "$NAME" || \
  aws redshift-serverless create-namespace --namespace-name "$NAME" --db-name dev \
    --manage-admin-password --admin-username admin \
    --iam-roles "$RS_ROLE" --default-iam-role-arn "$RS_ROLE" >/dev/null
exists aws redshift-serverless get-workgroup --workgroup-name "$NAME" || \
  aws redshift-serverless create-workgroup --workgroup-name "$NAME" --namespace-name "$NAME" --base-capacity 8 >/dev/null

echo "== Code and reference files"
aws s3 cp src/mdp/spark/job.py "s3://$BUCKET/code/job.py"
aws s3 cp configs/reference/taxi_zone_lookup.csv "s3://$BUCKET/reference/taxi_zone_lookup.csv"
[ -f configs/reviews/tlc_yellow.csv ] && aws s3 cp configs/reviews/tlc_yellow.csv "s3://$BUCKET/reviews/tlc_yellow.csv"

echo "== Waiting for the Redshift workgroup, then creating tables"
until [ "$(aws redshift-serverless get-workgroup --workgroup-name "$NAME" --query workgroup.status --output text)" = "AVAILABLE" ]; do sleep 10; done
python -m mdp.aws.redshift --workgroup "$NAME" --iam-role "$RS_ROLE" --warehouse "s3://$BUCKET/warehouse" --ddl

cat <<EOF

Done. Set these Airflow Variables (or run the lines below where Airflow is installed):
  airflow variables set mobility_bucket            $BUCKET
  airflow variables set mobility_emr_app_id        $APP_ID
  airflow variables set mobility_emr_role_arn      $EMR_ROLE
  airflow variables set mobility_redshift_workgroup $NAME
  airflow variables set mobility_redshift_role_arn $RS_ROLE
  airflow variables set mobility_repo              $(pwd)

Cost control: EMR Serverless stops itself after 5 idle minutes; Redshift Serverless bills only while
queries run. Remove everything with:  BUCKET=$BUCKET REGION=$REGION bash infra/teardown.sh
EOF
