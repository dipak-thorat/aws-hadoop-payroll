SELECT s.period, s.department_id, d.department, COUNT(*) AS employees,
       SUM(days_paid) AS paid_days, SUM(basic + hra + allowance) AS gross_cents,
       SUM(pf + tax) AS deductions_cents,
       SUM(basic + hra + allowance - pf - tax) AS net_cents
FROM silver s JOIN departments d ON s.department_id = d.department_id
GROUP BY s.period, s.department_id, d.department
