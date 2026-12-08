-- Author: Paul Kim
-- STEP 1 (after xcheck_llm.py finishes): blind verification list. Save results to a NEW restricted Google Sheet
-- ("xcheck verification", shared with the team only). No group column: the verifier must not know top vs control.
-- Every claimed record is listed, plus 10 random NONE_FOUND rows the verifier searches by hand (miss check).
SELECT r.blind_id, s.provider_name, s.city, s.spec, s.provider_type,
  r.status AS llm_status, r.event_year AS llm_year, r.summary AS llm_summary, r.identity_evidence AS llm_identity,
  r.source_urls AS llm_sources, r.grounding_urls, IF(r.status = 'NONE_FOUND', 'MISS CHECK: search yourself', 'VERIFY CLAIM') AS task,
  '' AS verified_status, '' AS same_provider, '' AS source_opened, '' AS verifier, '' AS verifier_note
FROM medicare_gold.xcheck_results r JOIN medicare_gold.xcheck_sample s USING (blind_id)
WHERE r.status != 'NONE_FOUND'
   OR r.blind_id IN (SELECT blind_id FROM medicare_gold.xcheck_results WHERE status = 'NONE_FOUND'
                     ORDER BY FARM_FINGERPRINT(CONCAT(CAST(blind_id AS STRING), 'miss-2026')) LIMIT 10)
ORDER BY blind_id;
-- Verifier fills: verified_status = one of NONE_FOUND, CONVICTED_OR_PLEADED, CHARGED, CIVIL_SETTLEMENT, EXCLUDED,
-- LICENSE_ACTION, OTHER_ADVERSE, WRONG_PROVIDER, SOURCE_MISSING; same_provider = Y/N; source_opened = the URL actually read.

-- STEP 2: raw LLM output by group (run any time; this is the model's claim rate, not the result).
SELECT s.grp, r.status, COUNT(*) AS n
FROM medicare_gold.xcheck_results r JOIN medicare_gold.xcheck_sample s USING (blind_id)
GROUP BY 1, 2 ORDER BY 1, 2;

-- STEP 3 (only after every row in the sheet is verified): unblind. Paste blind_id + grp next to the sheet with a
-- VLOOKUP, then count verified hits per group. Pre-registered hit = verified_status in
-- (CONVICTED_OR_PLEADED, CHARGED, CIVIL_SETTLEMENT, EXCLUDED) AND same_provider = Y. Probes are reported separately.
SELECT blind_id, grp, provider_id, pair_id FROM medicare_gold.xcheck_sample ORDER BY blind_id;
