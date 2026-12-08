-- Author: Paul Kim
-- BigQuery view medicare_gold.v_queue_links, exported from INFORMATION_SCHEMA.VIEWS on Dec 8, 2026.
CREATE OR REPLACE VIEW medicare_gold.v_queue_links AS
SELECT SUBSTR(TO_HEX(SHA256(q.npi)), 1, 8) AS provider_id, q.yr, q.rank, m.tier, m.method, m.rank_in_npi, m.doc_number, m.corp_name, m.sb_status, m.filing_type, ROUND(m.name_sim, 2) AS name_sim, m.officer_title FROM medicare_gold.fl_review_queue q JOIN medicare_gold.entity_match m ON m.npi = q.npi;
