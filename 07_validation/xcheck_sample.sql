-- Author: Paul Kim
-- Cross-check sample: top 50 of the 2024 Florida queue, 50 one-to-one matched controls, 2 known-positive probes.
-- Control = a 2024 Florida provider NOT in the 500-provider queue (same definition as the later-exclusion test).
-- Each top-50 provider gets its own control: same specialty, closest 2024 paid amount (within 2x), no control reused.
-- Matching runs in two rounds within specialty; a top provider still unmatched (thin specialties) gets the closest
-- not-queued provider of the same provider type in any specialty.
-- Rows are shuffled so the checker cannot tell which group a provider came from.
-- This table holds provider names: keep it out of Looker, decks and shared links.
CREATE OR REPLACE TABLE medicare_gold.xcheck_sample AS
WITH queued AS (SELECT CAST(npi AS STRING) AS npi FROM medicare_gold.fl_review_queue WHERE yr = 2024),
top AS (
  SELECT CAST(npi AS STRING) AS npi, spec, pay_std, provider_name, prac_city, CAST(entity_type AS STRING) AS entity_type
  FROM medicare_gold.fl_review_queue WHERE yr = 2024 AND rank <= 50
),
cand AS (
  SELECT CAST(p.npi AS STRING) AS npi, p.spec, p.pay_std, p.provider_name, p.prac_city, CAST(p.entity_type AS STRING) AS entity_type
  FROM medicare_gold.provider_scores p
  WHERE p.yr = 2024 AND p.state = 'FL' AND p.provider_name IS NOT NULL AND p.pay_std > 0
    AND CAST(p.npi AS STRING) NOT IN (SELECT npi FROM queued)
),
pairs AS (
  SELECT t.npi AS t_npi, c.npi AS c_npi, ABS(LN(c.pay_std) - LN(t.pay_std)) AS dist
  FROM top t JOIN cand c ON c.spec = t.spec
  WHERE ABS(LN(c.pay_std) - LN(t.pay_std)) <= LN(2)
),
r1 AS (  -- each candidate goes to its nearest top provider, then each top provider takes its nearest candidate
  SELECT t_npi, c_npi, dist FROM (
    SELECT * FROM pairs QUALIFY ROW_NUMBER() OVER (PARTITION BY c_npi ORDER BY dist, t_npi) = 1)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY t_npi ORDER BY dist, c_npi) = 1
),
r2 AS (
  SELECT t_npi, c_npi, dist FROM (
    SELECT * FROM pairs
    WHERE t_npi NOT IN (SELECT t_npi FROM r1) AND c_npi NOT IN (SELECT c_npi FROM r1)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY c_npi ORDER BY dist, t_npi) = 1)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY t_npi ORDER BY dist, c_npi) = 1
),
m12 AS (SELECT *, 'same specialty' AS match_rule FROM r1 UNION ALL SELECT *, 'same specialty' FROM r2),
r3 AS (
  SELECT t.npi AS t_npi, c.npi AS c_npi, ABS(LN(c.pay_std) - LN(t.pay_std)) AS dist, 'same type, other specialty' AS match_rule
  FROM top t JOIN cand c ON c.entity_type = t.entity_type
  WHERE t.npi NOT IN (SELECT t_npi FROM m12) AND c.npi NOT IN (SELECT c_npi FROM m12)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY c.npi ORDER BY ABS(LN(c.pay_std) - LN(t.pay_std)), t.npi) = 1
      AND ROW_NUMBER() OVER (PARTITION BY t.npi ORDER BY ABS(LN(c.pay_std) - LN(t.pay_std)), c.npi) = 1
),
matched AS (SELECT * FROM m12 UNION ALL SELECT * FROM r3),
probe AS (
  SELECT CAST(npi AS STRING) AS npi, spec, pay_std, provider_name, prac_city, CAST(entity_type AS STRING) AS entity_type
  FROM medicare_gold.fl_review_queue
  WHERE yr = 2024 AND SUBSTR(TO_HEX(SHA256(CAST(npi AS STRING))), 1, 8) IN ('d190a7da', 'ed6de119')
),
allrows AS (
  SELECT 'top50' AS grp, t.*, t.npi AS pair_npi, CAST(NULL AS STRING) AS match_rule FROM top t
  UNION ALL
  SELECT 'control', c.*, m.t_npi, m.match_rule FROM matched m JOIN cand c ON c.npi = m.c_npi
  UNION ALL
  SELECT 'probe', p.*, CAST(NULL AS STRING), CAST(NULL AS STRING) FROM probe p
)
SELECT ROW_NUMBER() OVER (ORDER BY FARM_FINGERPRINT(CONCAT(npi, 'shuffle-2026'))) AS blind_id,
  grp, npi, SUBSTR(TO_HEX(SHA256(npi)), 1, 8) AS provider_id, SUBSTR(TO_HEX(SHA256(pair_npi)), 1, 8) AS pair_id, match_rule,
  provider_name, INITCAP(prac_city) AS city, spec,
  IF(entity_type IN ('2', '2.0'), 'Organization', 'Individual') AS provider_type, ROUND(pay_std) AS paid_2024
FROM allrows;
