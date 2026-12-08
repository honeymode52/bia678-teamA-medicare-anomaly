-- Author: Paul Kim
-- BigQuery view medicare_gold.v_review_queue, exported from INFORMATION_SCHEMA.VIEWS on Dec 8, 2026.
CREATE OR REPLACE VIEW medicare_gold.v_review_queue AS
WITH best AS (
  SELECT CAST(npi AS STRING) AS npi, tier AS match_tier, COUNT(*) OVER (PARTITION BY npi) AS linked_entities
  FROM medicare_gold.entity_match
  WHERE TRUE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY npi ORDER BY rank_in_npi) = 1
)
SELECT SUBSTR(TO_HEX(SHA256(CAST(q.npi AS STRING))), 1, 8) AS provider_id, CAST(q.npi AS STRING) AS npi, q.rank, q.spec,
  IF(CAST(q.entity_type AS STRING) IN ('2', '2.0'), 'Organization', 'Individual') AS provider_type,
  q.prac_city, CAST(q.prac_zip5 AS STRING) AS zip,
  CONCAT(INITCAP(q.prac_city), ', FL ', CAST(q.prac_zip5 AS STRING), ', USA') AS map_address,
  ROUND(q.priority, 0) AS priority, ROUND(q.excess_pay, 0) AS dollars_at_risk,
  ROUND(q.pay_std, 0) AS paid, ROUND(q.unscored_pay, 0) AS unscored_pay, q.flagged_lines,
  q.top_hcpcs, q.top_hcpcs_desc,
  ROUND(LEAST(GREATEST(q.max_z_spb, -10), 10), 1) AS max_z_intensity,
  ROUND(LEAST(GREATEST(q.max_z_yoy, -10), 10), 1) AS max_z_growth,
  q.on_leie, q.npi_deactivated, IFNULL(b.match_tier, 'No link') AS match_tier, IFNULL(b.linked_entities, 0) AS linked_entities,
  CONCAT('https://npiregistry.cms.hhs.gov/provider-view/', CAST(q.npi AS STRING)) AS npi_registry_url
FROM medicare_gold.fl_review_queue q
LEFT JOIN best b ON b.npi = CAST(q.npi AS STRING)
WHERE q.yr = 2024;
