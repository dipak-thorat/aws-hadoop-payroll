#!/usr/bin/env bash
set -euo pipefail
: "${JDBC_URL:?}" "${READ_USER:?}" "${PASSWORD_FILE:?}" "${RUN_ID:?}" "${S3_ROOT:?}"
[[ $RUN_ID =~ ^[a-zA-Z0-9_-]+$ && $S3_ROOT == s3a://* ]] || exit 2
target="/payroll/raw/$RUN_ID"
# The source view supplies canonical UTC strings and already prorated pay components.
sqoop import --connect "$JDBC_URL" --username "$READ_USER" --password-file "$PASSWORD_FILE" \
  --table payroll_export --columns employee_id,period,department_id,days_paid,basic,hra,allowance,pf,tax,modified,seq \
  --fields-terminated-by ',' --num-mappers 1 --target-dir "$target"
hadoop distcp "$target" "$S3_ROOT/raw/$RUN_ID"
beeline -u "${HIVE_URL:?}" --hivevar batch="$target" -f raw.sql
