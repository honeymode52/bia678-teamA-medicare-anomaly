# Final report: Medicare Billing Anomaly Detection at Scale

BIA 678-A Big Data Technologies, Stevens Institute of Technology, Fall 2026
Team A: Halima Younus, Jeffrey Remley, Lyne Chirimumimba, Paul Kim. Instructor: Prof. Venu Guntupalli.
Presented December 8, 2026. Deck: [docs/BIA678_TeamA_Final_Presentation.pdf](docs/BIA678_TeamA_Final_Presentation.pdf).

> The system flags providers for review. It never determines that fraud occurred. Every dollar figure called "at risk" below is payment above what national peers would imply, a signal for a reviewer and not an estimate of loss.

This report follows the six criteria set for the final project: problem and objective, data, pre-processing and ETL, solution, metrics, and the outcomes of scaling up and scaling out. Each section explains why we made a choice and links to the code that carries it out. Every number comes from a Spark job log, a BigQuery query or a hand check the team ran, unless a source is named.

## Results at a glance

| What we measured | Result |
|---|---|
| Billing lines scored against national peers, 2019 to 2024 | 58,673,513; paid reconciles to the dollar with the CMS totals for every year |
| Full six-year scoring run on the largest cluster (7 workers, 16 vCPUs) | 1,148 s, about 19 minutes |
| Scale out: 2 to 7 workers (3.5x the executor cores) | 2.63x faster, 75% efficiency |
| Scale up: 1 to 6 years of data on 4 workers | about 296 s fixed plus 258 s per year (R² 0.998) |
| Expected-billing model (GBTRegressor), test 2023 to 2024 | R² 0.908 against 0.219 for a specialty-median baseline |
| Exclusion classifier (GBTClassifier), test 2022 to 2023 | ROC-AUC 0.80 and 10.4x lift at the top 1%, but precision there is only 0.30% |
| Registry links for Florida billing organizations | 952 of 4,195 linked High or Medium; 25 of 25 High links verified by hand; 75% get no link |
| Cost | about $0.30 of compute per six-year run; $34.82 for the whole project |

The short version: Spark made a six-year national scoring run take minutes and cost cents. It did not make the output more trustworthy. Without fraud labels, the strongest claim we can make is that the queue is a defensible way to decide where a reviewer looks first.

---

## 1. Problem statement and objective

### The problem

Medicare Part B paid $96.55 billion (standardized) in 2024 across 9.8 million provider, billing-code and setting lines in our data. CMS's own audit program, Comprehensive Error Rate Testing (CERT), estimates that 9.94% of Part B provider payments, $12.45 billion, were improper in its FY2026 report (claims from July 2024 to June 2025) [8]. CMS is explicit that most of that is documentation error, not fraud. The point for us is narrower. A program integrity team cannot open every provider, and no public dataset says which providers committed fraud, so a standard supervised fraud model is not an option. The practical question is prioritization:

**With limited review capacity, which Florida providers should a reviewer open first, and can each choice be explained?**

### Objectives (from the November 3 proposal)

1. Profile every Part B provider in the country against national peers.
2. Flag unusual billing with transparent rules plus Spark MLlib models.
3. Link Florida providers to the state business registry (Sunbiz) with a distributed fuzzy join.
4. Rank 500 Florida providers a year for review.
5. Measure how runtime and cost change with data size and cluster size.

All five ran on the full data. Section 5 sets each proposal target against the result, including the one we missed.

### Who would use it, and when

The intended user is a program integrity manager deciding where the next K reviews go. K = 500 providers a year is our assumption, a business rule the decision owner would set. The same scores rolled up by specialty, code family and state serve a second, annual decision: where to put review capacity. The newest CMS data year is 2024, about two years old, so this is a retrospective review queue, not real-time detection.

### Scope

National data is used for peer baselines, because rare billing codes need every provider in the country to form a fair comparison group. Florida is used for registry matching, the review queue and the dashboard, because Florida publishes free quarterly bulk business-registry data with officer names. Medicare Advantage and real-time monitoring are out of scope.

### Why big data tools

- **Volume across time.** 58.7 million billing lines over six years. Peer medians and median absolute deviations are computed with window functions over about 60,000 peer groups a year.
- **A join with no shared key.** Florida's registry has 13 million entities and 21 million officer rows, and none of them carries a provider ID. Linking them to billing organizations means fuzzy name matching at scale.
- **Repetition.** About 51.5 GB of raw files that change with every CMS release, so the pipeline has to be rerunnable end to end.
- **The scaling study itself** is part of the assignment.

To be honest about it: 58.7 million rows is not huge. One large machine running DuckDB was a credible alternative for a single year. Spark earns its place on the six-year national peer statistics, the registry join and the scaling study.

---

## 2. Data

Seven public files, about 51.5 GB raw, all loaded in full into `gs://medicare-db68ab09/bronze/`. The proposal's estimates were replaced with counted rows.

| Source | Rows counted | Format and quirk | Role |
|---|---|---|---|
| CMS Part B by Provider and Service, 2019 to 2024 [1] | 58,673,513 lines (2019 10,140,228; 2020 9,449,361; 2021 9,886,177; 2022 9,755,427; 2023 9,660,647; 2024 9,781,673) | CSV, the same 28 columns every year; CMS suppresses lines from 10 or fewer beneficiaries | Billing facts and peer baselines |
| CMS Part B by Provider [1] | 7,302,541 NPI-years | CSV | Independent totals for reconciliation |
| NPPES NPI registry [2] | 9,891,116 NPIs; 866,962 other names; 1,284,848 practice locations | CSV, about 11 GB; current snapshot only | Names, entity type, authorized official |
| NPPES deactivated NPIs [2] | 360,014 | Arrived as a spreadsheet with a title row above the header; reparsed | Deactivation flag |
| Medicare FFS Public Provider Enrollment (PPEF) [3] | 3,030,022 enrollments; 3,996,400 reassignments | CSV | Loaded; reassignment links not used |
| Florida Sunbiz corporate file [4] | 12,987,601 entities; 21,113,145 officer rows | Fixed width, 1,440 characters per row, no header; 71% of entities inactive | Registry matching |
| OIG List of Excluded Individuals/Entities (LEIE) [5] | 84,093 (Nov 18 file); 84,224 (Nov 30 file) | CSV, monthly; reinstated parties drop off | Weak label and monthly alert |

**The grain** is one row per rendering provider (NPI) x HCPCS billing code x place of service x year. Standardized pay is services times CMS's average standardized amount, which removes geographic pay differences so lines can be compared across states.

**What the data cannot tell us.** These limits shape every result that follows:

- CMS suppression: the detail file covers 79.2% of services and 83.0% of payments. About 17% of payments cannot be scored, and small billers are invisible.
- Lines are aggregates. There are no patients, claims or dates of service.
- NPPES and Sunbiz are November 2026 snapshots matched against 2019 to 2024 billing.
- The LEIE lists only exclusions still in effect and lags billing by years. It is a small, biased and late label, never ground truth.
- No public dataset labels fraud.

---

## 3. Pre-processing and ETL

### Architecture

The pipeline is a medallion layout on one Google Cloud project in `us-central1`, so no data crosses regions.

| Layer | Tool | What happens there |
|---|---|---|
| Bronze | Cloud Storage | Raw CSV and fixed-width files, unchanged, for provenance |
| Silver | Dataproc, PySpark | Explicit schemas, typed Parquet partitioned by year and state, rejects tables |
| Gold | Dataproc, Spark SQL and MLlib | Measures, peer statistics, scores, registry matches, models |
| Serve | BigQuery (`medicare_gold`) | Gold tables plus views that show only hashed provider IDs |
| Deliver | Looker Studio; Google Sheets and AppSheet | Dashboard with a monthly PDF; review form and outcome log |
| Monthly | Cloud Scheduler and a Cloud Run function | Exclusion-list download, checks, load, alerts |

Every heavy step is a submitted batch job (`gcloud dataproc jobs submit pyspark`), not a notebook cell. The notebook kernel died twice early on, and submitted jobs also make each stage rerunnable on its own. Interactive clusters delete themselves after 30 idle minutes; scaling clusters delete themselves at the end of a workflow.

| Stage | Cluster | Wall time |
|---|---|---|
| Silver: Part B, NPPES, PPEF, Sunbiz, LEIE | 1 node, 4 vCPU, memory capped | 2,437 s (Sunbiz alone 2,010.8 s) |
| Registry matching | 1 master + 2 workers, 12 vCPU | 1,014.6 s |
| Scoring, six years (v3.1) | 1 master + 2 workers, 12 vCPU | 1,645.2 s |
| Models | 1 master + 2 workers, 12 vCPU | 5,560.7 s |
| Scaling runs, six years | n2-standard-2, 2, 4 and 7 workers | 3,014 / 1,864 / 1,148 s |

### Silver: one typed Parquet copy of every source

Code: [01_silver/silver_rest.py](01_silver/silver_rest.py), [01_silver/silver_sunbiz_leie.py](01_silver/silver_sunbiz_leie.py).

- **No `inferSchema` on multi-gigabyte CSVs.** Columns are read as text and numbers are cast once, explicitly.
- **Part B:** each of the six years is read separately and combined with `unionByName`, so a change in column order between CMS releases cannot shift values into the wrong column. For the detail file, rows without an NPI, services or beneficiaries go to a rejects table. Result: 58,673,513 rows, 0 rejects, 3.27 GB of Parquet, 290.4 s. The by-Provider step in `silver_rest.py` shows the pattern; the detail step itself, which writes `silver/partb_prov_svc/`, was run interactively and is not in this repository as a script (see the limitations in section 7).
- **Sunbiz** has no header. Every field is cut with `substring()` at the character positions in the state's file definition (corporation number 1 to 12, name 13 to 204, status and filing type 205 to 220, principal ZIP 335 to 344, six officer blocks from position 669). Every row was checked at exactly 1,440 characters, and all passed. The six officer blocks are exploded into one row per officer, 21,113,145 rows. This one file took 83% of ingestion time.
- **LEIE:** an all-zero NPI means the NPI is missing, so it is turned into a null; the exclusion date is parsed to a number.
- **Writes are partitioned by year and state,** so gold jobs read one year at a time.

Ingestion time by source: Sunbiz 2,010.8 s, Part B detail 290.4 s, NPPES 107.1 s, PPEF 22.7 s, LEIE 6.2 s.

**What broke.** On the 4 vCPU development node the driver died without an error until memory was capped (`spark.driver.memory=2g`, `spark.executor.memory=3g`, two executors of two cores). Caching the Sunbiz entity table ran out of memory; writing entities to Parquet and reading them back fixed it. That is why there are two silver scripts: `silver_sunbiz_leie.py` is the rerun of the Sunbiz and LEIE steps with the write-then-read fix.

### Integration checks, rerun on every scoring version

Because there are no labels, correctness has to come from reconciliation:

- Scored line counts equal raw row counts for all six years, with 0 duplicate keys.
- Paid equals the national code-level totals to the dollar every year: $89.13B (2019), $79.17B (2020), $89.45B (2021), $87.82B (2022), $92.81B (2023), $96.55B (2024).
- Detail vs by-Provider totals across all 7,302,541 NPI-years: detail is lower for 90.5%, the NPI-year exists only in the by-Provider file for 6.4%, equal for 3.1%, and detail is never higher. The gap is CMS suppression; nothing is double counted.
- Dollars at risk agree across the line, provider and roll-up tables, with 0 flags without dollars and 0 capped z-scores without a z-score.
- One line was recomputed by hand from the raw CSV through BigQuery's external table and matched.

---

## 4. Solution

### 4.1 Measures and peer baselines

Code: [02_gold/gold_scores_v3.py](02_gold/gold_scores_v3.py). Summary by year: [results/peer_groups.csv](results/peer_groups.csv).

Every billing line is compared with providers who bill the same code in the same setting in the same year:

| Measure | Definition | Use |
|---|---|---|
| Intensity | services per beneficiary | scored and flagged |
| Growth | pay this year against the same line in the year just before | scored and flagged |
| Code share | provider's share of all state pay for the code | context only, never ranked |

Scores are robust z-scores on the log scale, z = (log x - peer median) / (1.4826 x MAD), capped at plus or minus 10. Medians and MADs resist the outliers we are looking for, and the log scale matters because both ratios are right-skewed: on raw values, z of 3 or more flagged 6% to 7% of lines with lopsided tails; on logs the tails balance and flag rates fall to about 2%.

**Peer levels.** Level 1 is specialty x code x place x year, nationally. If a group has fewer than 30 providers or no spread, level 2 drops specialty (code x place x year). For growth only, level 3 uses the code family (first three characters of the code). Every line records which level scored it.

The finding that justified the fallback: only 21% of level-1 groups reach 30 providers, yet they score 97% of the lines, because billing concentrates in common codes.

| 2024 | Groups | With 30+ providers |
|---|---|---|
| Level 1: specialty x code x place | 59,779 | 12,379 (20.7%) |
| Level 2: code x place | 8,939 | 3,966 (44.4%) |

Across all six years, intensity was scored at level 1 on 96.7% of 58.7M lines, level 2 on 2.6%, and 0.7% had no usable peers. Growth is empty for 2019 (no 2018 data) and 2021 (2020, the pandemic year, is never used as a base).

**Flags and dollars.** A growth flag needs z of 3 or more. An intensity flag needs z of 3 or more and at least 1.25x the peer median, a floor that stops near-zero-spread codes from flagging trivial differences. Dollars at risk are pay above what the peer median implies, on flagged lines only. Priority per line is dollars at risk x the number of measures flagged, summed per provider; the Florida queue is the top 500 providers by priority each year.

**A Spark memory lesson.** `percentile_approx` at its default accuracy of 10,000 ran out of memory across about 60,000 groups. Accuracy 200 was enough for medians.

### 4.2 Four scoring versions, each rejected by reading its own output

With no labels, no version could be rejected by a metric. Each was rejected because we read the queue it produced.

| Version | Change | What broke |
|---|---|---|
| v1 (rejected) | raw robust z | near-zero spread pushed z into the thousands; flu shots, COVID vaccines and blood draws topped the queue |
| v2 (presented Nov 17) | z on ratios capped at 10; rank = dollars at risk x flags | `LAG()` over a window returned the last year the provider billed, not the previous calendar year, leaving 181,921 lines with a prior year but no growth; `greatest()` ignores nulls, so capping turned missing z into -10 |
| v3 (not adopted) | log scale, peer fallback, consecutive-year growth | the mean-deviation fallback on zero-spread codes flagged lines 8% above a median of 1: 173,983 trivial flags in 2024 |
| v3.1 (frozen Nov 18) | code-family level for growth; 25% intensity floor | intensity flags 2.3% to 2.4% of lines a year, growth tails balanced |

The same top provider under each version shows why this mattered. Lab `67ea05ba` (2024) was rank 1 under v2 with $15.59M at risk but $42.95M of its billing unscored for lack of peers; rank 6 under v3 with $2.46M; and rank 1 under v3.1 with $43.08M at risk of $60.18M paid and nothing unscored. The v3.1 rules were fixed before the run, not tuned after seeing it.

### 4.3 What the scoring produces: Florida, 2024

Of $9,689.5M in Florida Part B pay in 2024:

- $8,537.2M (88.1%) was scored and met no flag rule.
- $820.4M (8.5%) was paid on lines that met a flag rule. Of that, $250.4M is what peers would imply and **$570.0M** is above it.
- $331.9M (3.4%) could not be scored: no usable peers or no comparable prior year.

The 500-provider queue holds $257.3M (45.1%) of the $570.0M. Rank 1 is a clinical laboratory whose genetic-test pay grew 26.8x in a year. Many deviations are legitimate: new therapies such as lecanemab (J0174) and faricimab (J2777) appear in the queue too, which is exactly why a flag is a prompt for review and not a finding. The top 20 of the queue, with hashed IDs, is in appendix A8 of the deck.

The 8.5% looks close to the CERT Part B rate. That is a coincidence of scale: one is the share of pay on lines that met our flag rules, the other a rate of payments that failed CMS medical review.

**Skin substitutes, a blind spot.** Peer statistics cannot flag a whole category that inflates, because the peers inflate too. A separate watchlist view ([06_serving/bigquery_views/v_watchlist_skin.sql](06_serving/bigquery_views/v_watchlist_skin.sql)) and a national code-growth view ([v_code_growth.sql](06_serving/bigquery_views/v_code_growth.sql)) cover it.

### 4.4 Entity resolution: linking billing organizations to the Florida registry

Code: [03_matching/match_entities.py](03_matching/match_entities.py).

Sunbiz has no NPI, so the join runs on names, ZIP codes and officers:

1. **Normalize names:** upper case, `&` to AND, strip punctuation and corporate suffixes (LLC, INC, CORP, PA, PLLC and similar).
2. **Generate candidates:** exact normalized name with a shared ZIP, or a shared ZIP plus a shared word outside the 300 most common Sunbiz words. This blocking keeps 4,195 organizations against 13 million entities tractable.
3. **Score** with trigram Jaccard similarity.
4. **Tier:** High = Jaccard at least 0.6 + shared ZIP + the NPPES authorized official is a Sunbiz officer. Medium = Jaccard at least 0.8 + shared ZIP. Lead = an officer relationship only, never treated as an identity match. Up to 5 links per NPI.

| Best link per organization | Count |
|---|---|
| High | 587 |
| Medium | 365 |
| Lead | 83 |
| No link | 3,160 (75%) |

The job takes 1,014.6 s on 12 vCPU. A hand check of 50 random links in Sunbiz's record search found High 25 of 25 the same business (Wilson 95% interval 87% to 100%), Medium 15 of 15 (80% to 100%) and Lead 7 of 10. Two caveats belong next to those numbers: 38 of the 40 High and Medium links checked were exact name matches, so the fuzzy part is barely tested, and one person did all the checking.

The first Lead rule (last name plus first initial) collided on common surnames, and 362 of 1,209 official Leads hit the 5-link cap. Leads now need the full first name.

**AQE skew join.** With skew-join handling on, matching took 1,014.6 s; off, 1,056.8 s, with identical output. One run each, so we read the 4% as no measurable difference at this size.

### 4.5 MinHashLSH against blocking

Code: [03_matching/lsh_compare.py](03_matching/lsh_compare.py), [03_matching/lsh_tier_check.py](03_matching/lsh_tier_check.py).

The proposal named Spark MLlib's MinHashLSH as the matching method, so we tested it against blocking on the Miami-Dade slice (ZIP3 331): 382 organizations, 681 names and 2,282,075 Sunbiz entities, 1.55 billion possible pairs.

| Method | Pairs scored | Join time | Blocking pairs recovered | Extra same-ZIP pairs (Jaccard ≥ 0.6) |
|---|---|---|---|---|
| ZIP + uncommon-word blocking | 30,227 | 20.8 s | 196 (baseline) | 0 |
| MinHashLSH, 1 table | 7.8M | 24 s | 92.9% | 116 |
| MinHashLSH, 3 tables | 20.4M | 35 s | 99.0% | 158 |
| MinHashLSH, 5 tables | 35.4M | 52 s | 100% | 161 |
| MinHashLSH, 10 tables | 76.7M | 94 s | 100% | 161 |

Spark's MinHashLSH ORs its hash tables with no AND banding, so unrelated names still collide and candidate work grows with every table. Recall saturates at 5 tables.

Blocking missed 45% of qualifying pairs in the slice, so the real question was whether the missed pairs matter. The statewide tier check (all 25 Florida ZIP3 areas, 11,945,827 entities, 5 tables, 1,113 s) found 460 pairs only LSH saw. Of those, 447 (97%) fail the tier rules; 13 pass, and only 8 organizations would gain a link they lack today. The decision rule was set before the run: fewer than about 20 organizations means document it and keep blocking. Blocking stays in production; MinHashLSH became the recall check.

### 4.6 MLlib models

Code: [04_models/models.py](04_models/models.py), [04_models/ablation.py](04_models/ablation.py). Metrics: [results/model_metrics_v1.csv](results/model_metrics_v1.csv).

Features are built per provider-year (6,833,843 provider-years): log patients, distinct codes and lines, office share, prior-year pay, priority, excess pay, maximum z per measure, flag shares, unscored share, specialty, state and entity type. Both models use time-based splits, because a random split would leak a provider's future billing into training.

**Expected-billing model (GBTRegressor).** Target: log(1 + standardized pay). Trained on 2019 to 2022, tested on 2023 and 2024.

| Test 2023 to 2024 | GBTRegressor | Specialty-median baseline |
|---|---|---|
| R² | 0.908 | 0.219 |
| RMSE (log pay) | 0.475 | 1.381 |
| MAE (log pay) | 0.317 | 1.022 |

Top features: patients 0.63, specialty 0.19, prior-year pay 0.13. Because the model explains 91% of the variance in log pay, its residual is a meaningful "billing above expectation" signal.

**Exclusion classifier (GBTClassifier).** Label: the provider appears on the LEIE with an exclusion date after the data year. Trained on 2019 to 2021 (2,334 positives, 5% of negatives sampled, positives weighted), tested on 2022 to 2023 (2,324,137 provider-years, 671 positives). CrossValidator over tree depth chose depth 3 with 40 trees and took 4,776.9 s of the 5,560.7 s job (86%).

Two snapshot fields, `on_leie` and `npi_deactivated`, were kept out of the features. They are November 2026 snapshots and would leak the label. Providers excluded before the end of the data year were dropped.

| Test 2022 to 2023 | Value |
|---|---|
| ROC-AUC | 0.80 |
| PR-AUC | 0.0018, about 6x the 0.029% base rate |
| Precision in the top 1% | 0.30% |
| Recall in the top 1% | 10.4% |

The honest read: a 10x lift still means 332 of every 333 providers in the top 1% were not excluded later. ROC-AUC flatters extreme imbalance. Positives also shrink with follow-up time (978 for 2019, 144 for 2024), so recent years cannot be judged yet.

**Unsupervised second opinion.** KMeans (k = 8) distance to the nearest centre and GaussianMixture (k = 8) log-likelihood on standardized anomaly features.

**Ablation.** Fixed GBT settings, no cross-validation:

| Features | ROC-AUC | Hits in top 1% | Hits in top 5% |
|---|---|---|---|
| All | 0.80 | 70 (10.4x) | 218 (6.5x) |
| Without specialty | 0.72 | 61 (9.1x) | 159 (4.7x) |
| Specialty only | 0.74 | 55 (8.2x) | 123 (3.7x) |

Specialty alone gets most of the lift, so much of the classifier is learning which specialties get excluded, not billing behaviour. Billing behaviour alone does about as well, and the two combine. One split and one seed, so 55 against 61 is within noise.

### 4.7 Serving and delivery

Code: [06_serving/](06_serving/).

- **BigQuery** holds the gold tables. People only ever query views, and every view replaces the NPI with an 8-character hashed ID, `SUBSTR(TO_HEX(SHA256(npi)), 1, 8)`. View definitions: [06_serving/bigquery_views/](06_serving/bigquery_views/).
- **Looker Studio** shows an overview map of Florida, the shortlist, a provider detail page with every billing line, its peer median, its z-score and its dollars at risk, strategic trends and registry-link coverage. A PDF of the report goes to the team monthly.
- **AppSheet** runs on a Google Sheet exported from `v_review_queue`: a queue, a map with pins colored by risk and a review form whose outcomes (Open, Cleared, Referred, Needs info) are written back. The five reviews logged so far are all marked TEST.
- **Monthly exclusion alert** ([06_serving/leie_alert/main.py](06_serving/leie_alert/main.py)): Cloud Scheduler triggers a Cloud Run function that downloads OIG's full LEIE file, refuses a bad file (the header must match the 18 LEIE columns and there must be at least 60,000 rows) before overwriting anything, loads BigQuery, matches the queue on NPI and writes new alerts to the review Sheet. The Sheet ID comes from an environment variable, not the code.

---

## 5. Metrics to track performance

### What we check on every run

| Metric | Latest value | Watch rule | Where it lives |
|---|---|---|---|
| Integration: rows, keys, paid against raw files | All pass, all 6 years | Any mismatch: do not publish the run [P] | job log |
| Peer coverage: lines scored at level 1 | 96.7%; no usable peers 0.7% | No-peer share above 2%: review peer rules [P] | `line_scores` |
| Flag rate | Intensity 2.4% of lines; growth 2.2% of scored lines | A move of more than 1 point in a year: check for a data or rule change [P] | `line_scores` |
| Expected-billing model R² | 0.908 (baseline 0.219) | Under 0.8 (proposal target): retrain | `model_metrics` |
| Lift at top 1%, later exclusions | Classifier 10.4x; rule priority 6.0x | Under 2x (proposal target) | `model_metrics` |
| Rank stability, top 1,000 (Jaccard) | 0.20 (2023 to 2024) | Target 0.4: missed | `model_metrics` |
| Later exclusions in the queue | 2 of 500 vs 0.020% of others (p = 0.0056) | Every monthly LEIE run | `leie_alerts` |
| Registry link coverage, queued organizations | 72% | Below 60%: hand-check more links | Looker |
| Runtime and cost per six-year run | 1,148 s, about $0.30 (7 workers) | Over 1.5x the fitted time [P], or over $5 (proposal target) | stage times, Billing |

[P] marks a threshold we propose here that is not yet automated.

### Proposal targets against results

| Metric | Target (Nov 3) | Result | Verdict |
|---|---|---|---|
| Expected-billing model R², test 2023 to 2024 | > 0.8 | 0.908 (baseline 0.219) | Met |
| Classifier PR-AUC | ≥ 2x label rate | 0.0018 = 6x a 0.029% base rate; precision at 1% is 0.30% | Met, weak |
| Lift at top 1% against later exclusions | > 2x | Classifier 10.4x; rule priority 6.0x | Met |
| Known anomaly: skin substitutes in the top 1% of code growth | Present | 8 of 35 (2022), 8 of 35 (2023), 11 of 36 (2024) | Met |
| Top-1,000 rank stability (Jaccard) | > 0.4 | 0.20 to 0.33 | Missed |
| Registry match precision, High tier | ≥ 80% | 25 of 25 (87% to 100%); fuzzy matches barely tested | Met |
| Cost per full run | < $5 | about $0.30; project total $34.82 | Met |

Six of seven met, but two verdicts need context. The PR-AUC target was relative to a base rate of three in ten thousand, so it was a weak bar. Stability missed outright: only 20% to 33% of the national top 1,000 repeat from one year to the next (0.280, 0.327, 0.248, 0.213, 0.197 for 2019-20 through 2023-24). Some churn is real change, such as 2023 COVID-test billing, but a single year's ranking should not be trusted on its own.

### Lift of every score against later exclusions

Test 2022 to 2023, 671 later exclusions:

| Score | Lift at top 1% | Lift at top 5% |
|---|---|---|
| LEIE classifier | 10.43 | 6.50 |
| Composite (rule priority + regressor residual) | 6.41 | 2.65 |
| Rule priority | 5.96 | 3.49 |
| KMeans distance | 5.96 | 3.49 |
| Regressor residual | 4.32 | 2.41 |

Rule priority and KMeans had identical hit counts at both cut-offs, which looked like a bug. A check in BigQuery showed 0 nulls, a correlation of 0.07, and only 8 shared positives of 40 at the top 1%. It is a coincidence; the two methods mostly catch different providers.

### Two checks from outside the pipeline

**Later exclusions** ([06_serving/leie_alert/](06_serving/leie_alert/)). Using the LEIE file of November 30, 2 of the 500 providers in the 2024 queue (0.40%) were excluded after 2024, against 16 of 79,693 Florida providers not queued (0.020%): about 20x, one-sided Fisher exact p = 0.0056. It rests on two events, both near the bottom of the queue, and one is an administrative exclusion. A signal, not proof.

**Blind public-records cross-check** ([07_validation/](07_validation/)). The top 50 of the 2024 queue and 50 matched controls (same specialty and closest 2024 pay where possible) were shuffled under blind IDs and looked up by Gemini 3 Flash with Google Search grounding on Vertex AI. The hit definition was written before the run, and every claimed hit was checked by hand. Verified hits: top 50 had 0, controls had 1 (p = 1.0); counting parent-company and owner records, 1 against 2 (p = 0.88). Three of the model's six claims in hit categories failed checking, one with a fabricated source URL, and it found only 1 of 2 known exclusions. So the LLM is allowed to produce leads for a person, never evidence, and it plays no part in scoring or matching. The sample table holds provider names, so it stays in a restricted BigQuery table; only the code is here.

What the two checks say together: the pipeline computes what its rules say, and the queue shows a thin signal against later exclusions. Whether queued providers have real billing problems is not established. Enforcement records lag billing by years, and 50 against 50 can only detect a near one-sided split.

---

## 6. Outcomes of scaling up and scaling out

### Method

Code: [05_scaling/gold_scores_scaling.py](05_scaling/gold_scores_scaling.py) and the workflow templates [scale_w2.yaml](05_scaling/scale_w2.yaml), [scale_w4.yaml](05_scaling/scale_w4.yaml), [scale_w7.yaml](05_scaling/scale_w7.yaml). Results: [05_scaling/results/scaling_results.csv](05_scaling/results/scaling_results.csv).

- `gold_scores_scaling.py` is a benchmark copy of the v3.1 scoring job with the logic unchanged. It refuses to run unless its output path is under `gold_scaling/`, so a benchmark run can never overwrite the production queue.
- Each configuration is a Dataproc workflow template that creates the cluster, runs the steps one after another and deletes the cluster. It runs server-side, so closing Cloud Shell does not stop it.
- Image 2.2 (Spark 3.5.3), n2-standard-2 master and workers. Each job writes its own stage times.
- One run per configuration, so small differences are noise. The single-node baseline in the proposal ([scale_s1.yaml](05_scaling/scale_s1.yaml)) was written but never run, so speedup is measured from the 2-worker cluster.

### Scaling out: same six years, more workers

| Run | Executor cores | VMs | Total s | Measures | Line scores | Provider queue | Strategic | Speedup | Efficiency | Est. cost |
|---|---|---|---|---|---|---|---|---|---|---|
| w2 | 4 | 3 | 3,014.4 | 474.4 | 1,893.6 | 258.3 | 355.4 | 1.00x | 100% | $0.29 |
| w4 | 8 | 5 | 1,864.0 | 308.4 | 1,186.2 | 150.3 | 197.1 | 1.62x | 81% | $0.30 |
| w7 | 14 | 8 | 1,148.1 | 188.3 | 712.6 | 101.3 | 129.6 | 2.63x | 75% | $0.30 |

3.5x the executor cores bought 2.63x the speed. Every stage sped up by between 2.5x and 2.7x from 2 to 7 workers, so no single stage is the bottleneck. Amdahl's law fitted to two points at a time puts the serial share at 23% (w2 to w4) and 13% (w2 to w7); with one run each, treat that as a range.

### Scaling up: same 4-worker cluster, more years

| Run | Years | Lines | Total s | Measures | Line scores | Provider queue | Strategic |
|---|---|---|---|---|---|---|---|
| w4_y1 | 2024 | 9,781,673 | 550.3 | 111.3 | 235.1 | 52.3 | 141.0 |
| w4_y2 | 2023 to 2024 | 19,442,320 | 836.5 | 143.1 | 441.3 | 79.3 | 159.8 |
| w4_y4 | 2021 to 2024 | 39,083,924 | 1,290.6 | 238.1 | 750.1 | 111.3 | 175.3 |
| w4_y6 | 2019 to 2024 | 58,673,513 | 1,864.0 | 308.4 | 1,186.2 | 150.3 | 197.1 |

A least-squares fit on the four points gives total time of about 296 s fixed plus 258 s per year of data (R² 0.998). By stage, in seconds per year and fixed seconds: line scores 186 and 49, measures 41 and 69, provider queue 19 and 37, strategic roll-ups 11 and 134. Line scoring carries the growth; the roll-ups are mostly fixed cost. Seconds per million rows fall from 56 (one year) to 32 (six years) as the fixed start-up cost is spread out.

The caveat: years are not equal work. 2021 has no growth scores by design, and the job scores each year in its own pass, so runtime tracks the number of yearly passes as much as the row count.

### Inside the 4-worker run: the Spark UI

Screenshots: [results/spark_ui/](results/spark_ui/). From the Spark 3.5.3 history server for the six-year run on four workers:

- **No skew problem.** Stage 12 reads all 58,673,513 lines in 77 tasks over 2.5 minutes. Task time: minimum 8 s, median 14 s, maximum 33 s. Shuffle read per task is 53.6 to 58.1 MiB. All 8 executor cores stay busy.
- **The drag is sequence.** 135 completed stages and 165 skipped (reused shuffle output). Jobs run mostly one after another; each year's scoring queries take about 3 minutes in sequence. Scoring one year at a time bounds memory on small clusters, and it costs parallelism.
- **Two full shuffles** of 12.4 GiB and 12.8 GiB sit behind the window functions. AQE coalesced shuffle partitions in the final plan (`AQEShuffleRead`).
- **Memory is not the brake.** 8 executors, 2,185 tasks, 4.0 hours of task time and 1.9 minutes of garbage collection.

The UI disappears when a workflow cluster deletes itself; the event logs stay in the Dataproc temp bucket and were opened with a history server afterwards.

If we wanted more speed, the next step would be scoring all years in one pass on a larger cluster, not tuning skew.

### Cost

| | Value |
|---|---|
| Whole project, September to December 2026 (Billing report) | $34.82 |
| Trial credit left | $265.38 of $300 |
| Estimated compute per six-year run at 2, 4 or 7 workers | about $0.30 |
| Proposal target per full run | under $5: met |

Cost is VMs times hours, so 8 VMs for 19 minutes costs about the same as 3 VMs for 50 minutes. For a batch job like ours, scaling out was close to free. The per-run figures are list-price estimates of job time only, because the Billing report was grouped by project and could not split out runs. Cluster start and stop, disks and idle time before auto-delete are not counted. The guards that kept the total low: idle auto-delete, self-deleting workflow clusters, one region and a 16 vCPU quota.

---

## 7. Lessons, limitations and next steps

### What broke and what we changed

| Problem | Cause | Change |
|---|---|---|
| Driver killed silently on the development node | default memory on 4 vCPU | memory caps; submitted jobs instead of notebooks |
| Out of memory caching Sunbiz and computing percentiles | 13M wide rows; `percentile_approx` accuracy 10,000 | write then read back; accuracy 200; more shuffle partitions; 12 vCPU cluster |
| 181,921 lines with a prior year but no growth | `LAG()` returns the last year billed, not the year before | consecutive-year rule and a `gap_prior` marker |
| Missing scores shown as -10 | `greatest()` skips nulls when capping | cap only non-null z |
| Rare codes unscored; trivial intensity flags | thin peer groups; zero spread | peer fallback to levels 2 and 3; 25% intensity floor |
| Registry Leads hitting the 5-link cap | last name plus first initial collides on common surnames | full first name required |
| MinHashLSH candidate explosion | no AND banding in Spark's LSH | blocking in production; LSH as recall check |
| Label leakage in the classifier | `on_leie` and deactivation are 2026 snapshots | excluded from features |
| Spark UI gone after the run | workflow cluster deleted itself | event logs read from the temp bucket |
| Benchmark runs could overwrite production | the queue table is a full overwrite | scaling copy refuses to run without a scratch path |

Most of what broke was memory on small machines and Spark functions that look right but answer a different question.

### Limitations

- No fraud labels exist. The LEIE drops reinstated parties, lags billing by years and has a base rate near 0.03% of provider-years.
- CMS suppression hides about 17% of payments and every small biller.
- The data is about two years old, so the queue is retrospective.
- NPPES and Sunbiz are November 2026 snapshots matched to older billing.
- One reviewer checked the registry links, almost all of them exact name matches, and 75% of organizations have no link at all.
- One run per scaling configuration and no single-node baseline.
- Rank stability missed its target.
- The Part B detail silver step that produced the 58.7M-line table was run interactively and is not in this repository as a script, so that one step cannot be rerun from here as written.
- Census geocoding and the enrollment reassignment links in the proposal were dropped.

### With more time

- Score all years in one pass on a larger cluster, repeat each scaling run three times and run the single-node baseline.
- Replace the code-family fallback with empirical-Bayes pooling for thin peer groups.
- Add a second reviewer and a fuzzy-only sample for registry links.
- Keep a persistent history server so the Spark UI survives cluster deletion.
- Use AppSheet review outcomes as labels once there are enough of them. That is the only route we see to the labels this problem lacks.

---

## 8. Contributions and AI use

| Member | Contribution |
|---|---|
| Halima Younus | Ingestion and silver jobs ([01_silver/](01_silver/)) |
| Jeffrey Remley | Entity resolution, MinHashLSH comparison, AQE skew-join test ([03_matching/](03_matching/)) |
| Lyne Chirimumimba | Measures, peer baselines and z-scores ([02_gold/](02_gold/)) |
| Paul Kim | Scoring v3.1, MLlib models, scaling runs, BigQuery hand-off, monthly LEIE alert, blind cross-check ([02_gold/](02_gold/), [04_models/](04_models/), [05_scaling/](05_scaling/), [06_serving/](06_serving/), [07_validation/](07_validation/)) |

Each script carries an `Author:` header line.

**AI use.** Claude (Anthropic) helped write PySpark, SQL and the Cloud Run code, read job logs and draft documents, including this report. Every number comes from a job log or query the team ran. Gemini 3 Flash was used only in the blind public-records test, whose claims were checked by hand. No AI is used in scoring or matching.

---

## Sources

1. CMS, Medicare Physician & Other Practitioners: by Provider and Service, by Provider, and methodology. https://data.cms.gov/provider-summary-by-type-of-service/medicare-physician-other-practitioners/medicare-physician-other-practitioners-by-provider-and-service
2. CMS, NPPES NPI downloadable files and deactivated NPI report. https://download.cms.gov/nppes/NPI_Files.html
3. CMS, Medicare Fee-for-Service Public Provider Enrollment. https://data.cms.gov/provider-characteristics/medicare-provider-supplier-enrollment/medicare-fee-for-service-public-provider-enrollment
4. Florida Department of State, Sunbiz quarterly data and corporate file definitions. https://dos.fl.gov/sunbiz/other-services/data-downloads/quarterly-data/
5. HHS-OIG, LEIE downloadable databases and exclusion authorities. https://oig.hhs.gov/exclusions/exclusions_list.asp
6. Apache Spark 3.5 documentation: MLlib MinHashLSH, GBT, Adaptive Query Execution. https://spark.apache.org/docs/3.5.3/
7. Google Cloud, Dataproc workflow templates and persistent history server. https://cloud.google.com/dataproc/docs
8. CMS, Medicare Fee-for-Service improper payment data (CERT), FY2026 report. https://www.cms.gov/data-research/monitoring-programs/improper-payment-measurement-programs/comprehensive-error-rate-testing-cert
