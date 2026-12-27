#!/usr/bin/env bash
set -euo pipefail
: "${JDBC_URL:?}" "${READ_USER:?}" "${PASSWORD_FILE:?}" "${RUN_ID:?}" "${S3_ROOT:?}"
[[ $RUN_ID =~ ^[a-zA-Z0-9_-]+$ && $S3_ROOT == s3a://* ]] || exit 2
target="/payroll/raw/$RUN_ID"
# The source view supplies canonical UTC strings and already prorated pay components.
window=()
if [[ -n ${LOWER_UTC:-} || -n ${UPPER_UTC:-} ]]; then
  pattern='^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$'
  [[ ${LOWER_UTC:-} =~ $pattern && ${UPPER_UTC:-} =~ $pattern && ! $LOWER_UTC > $UPPER_UTC ]] || exit 2
  window=(--where "modified >= '$LOWER_UTC' AND modified <= '$UPPER_UTC'")
fi
sqoop import --connect "$JDBC_URL" --username "$READ_USER" --password-file "$PASSWORD_FILE" \
  --table payroll_export "${window[@]}" --columns employee_id,period,department_id,days_paid,basic,hra,allowance,pf,tax,modified,seq \
  --fields-terminated-by ',' --num-mappers 1 --target-dir "$target"
hadoop distcp "$target" "$S3_ROOT/raw/$RUN_ID"
beeline -u "${HIVE_URL:?}" --hivevar batch="$target" -f raw.sql
