CREATE EXTERNAL TABLE IF NOT EXISTS payroll_history (
    employee_id STRING, period STRING, department_id STRING, days_paid STRING,
    basic STRING, hra STRING, allowance STRING, pf STRING, tax STRING,
    modified STRING, seq STRING
) PARTITIONED BY (batch_path STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE;

ALTER TABLE payroll_history ADD IF NOT EXISTS
PARTITION (batch_path='${hivevar:batch}') LOCATION '${hivevar:batch}';
