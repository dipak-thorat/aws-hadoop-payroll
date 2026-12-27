WITH ranked AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY employee_id,period ORDER BY modified DESC, seq DESC
    ) AS version_rank
    FROM versions
)
SELECT employee_id,period,department_id,days_paid,basic,hra,allowance,pf,tax,modified,seq
FROM ranked
WHERE version_rank = 1
