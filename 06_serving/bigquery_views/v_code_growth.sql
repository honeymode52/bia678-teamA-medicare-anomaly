-- Author: Paul Kim
-- BigQuery view medicare_gold.v_code_growth, exported from INFORMATION_SCHEMA.VIEWS on Dec 8, 2026.
CREATE OR REPLACE VIEW medicare_gold.v_code_growth AS
SELECT hcpcs, hcpcs_desc, yr, pay_std, providers,
  LAG(pay_std) OVER (PARTITION BY hcpcs ORDER BY yr) AS prev_pay,
  SAFE_DIVIDE(pay_std, LAG(pay_std) OVER (PARTITION BY hcpcs ORDER BY yr)) AS growth_x,
  REGEXP_CONTAINS(hcpcs, r'^(Q4[1-4][0-9]{2}|A20[0-9]{2})$') AS skin_substitute_range
FROM medicare_gold.national_code_trend;
