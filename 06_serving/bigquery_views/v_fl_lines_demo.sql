-- Author: Paul Kim
-- BigQuery view medicare_gold.v_fl_lines_demo, exported from INFORMATION_SCHEMA.VIEWS on Dec 8, 2026.
CREATE OR REPLACE VIEW medicare_gold.v_fl_lines_demo AS
SELECT SUBSTR(TO_HEX(SHA256(l.npi)), 1, 8) AS provider_id, l.* EXCEPT(npi) FROM medicare_gold.fl_line_scores l WHERE l.npi IN (SELECT npi FROM medicare_gold.fl_review_queue);
