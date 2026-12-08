-- Author: Paul Kim
-- BigQuery view medicare_gold.v_watchlist_skin, exported from INFORMATION_SCHEMA.VIEWS on Dec 8, 2026.
CREATE OR REPLACE VIEW medicare_gold.v_watchlist_skin AS
SELECT SUBSTR(TO_HEX(SHA256(npi)), 1, 8) AS provider_id, yr, spec, hcpcs, hcpcs_desc, ROUND(pay_std) AS paid, ROUND(spb, 1) AS spb, ROUND(spb_med, 1) AS spb_med, ROUND(SAFE_DIVIDE(spb, spb_med), 2) AS spb_ratio, ROUND(z_spb, 2) AS z_spb, ROUND(yoy, 2) AS yoy, ROUND(yoy_med, 2) AS yoy_med, ROUND(GREATEST(pay_std - expected_pay, 0)) AS pay_above_peer_median FROM medicare_gold.fl_line_scores WHERE REGEXP_CONTAINS(hcpcs, r'^(Q4[1-4][0-9]{2}|A20[0-9]{2})$') AND spb >= 2 * spb_med;
