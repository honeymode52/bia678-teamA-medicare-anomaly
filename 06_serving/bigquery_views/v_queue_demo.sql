-- Author: Paul Kim
-- BigQuery view medicare_gold.v_queue_demo, exported from INFORMATION_SCHEMA.VIEWS on Dec 8, 2026.
CREATE OR REPLACE VIEW medicare_gold.v_queue_demo AS
SELECT SUBSTR(TO_HEX(SHA256(q.npi)), 1, 8) AS provider_id, q.yr, q.rank, q.spec,
       p.Rndrng_Prvdr_City AS prac_city, p.Rndrng_Prvdr_Zip5 AS prac_zip5,
       SUBSTR(p.Rndrng_Prvdr_Zip5, 1, 3) AS zip3,
       q.prac_zip5 AS nppes_zip5,
       SUBSTR(q.prac_zip5, 1, 2) NOT IN ('32','33','34') AS nppes_address_outside_fl,
       q.top_hcpcs, q.top_hcpcs_desc,
       ROUND(q.excess_pay) AS dollars_at_risk, ROUND(q.priority) AS priority,
       CASE WHEN q.excess_pay >= 3000000 THEN '1. $3M+'
            WHEN q.excess_pay >= 1000000 THEN '2. $1M to $3M'
            WHEN q.excess_pay >=  500000 THEN '3. $500K to $1M'
            ELSE '4. Under $500K' END AS risk_tier,
       CASE WHEN q.excess_pay >= 3000000 THEN 4
            WHEN q.excess_pay >= 1000000 THEN 3
            WHEN q.excess_pay >=  500000 THEN 2
            ELSE 1 END AS risk_level,
       q.flagged_lines, q.lines, q.share_flag_lines,
       ROUND(LEAST(q.max_z_spb, 10), 1)   AS z_intensity,
       ROUND(LEAST(q.max_z_yoy, 10), 1)   AS z_growth,
       ROUND(LEAST(q.max_z_share, 10), 1) AS z_share_context,
       q.npi_deactivated, q.on_leie
FROM medicare_gold.fl_review_queue q
LEFT JOIN medicare_gold.partb_prov p
  ON p.Rndrng_NPI = q.npi AND p.data_year = q.yr;
