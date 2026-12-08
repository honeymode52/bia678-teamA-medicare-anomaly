# Medicare Billing Anomaly Detection at Scale

BIA 678-A Big Data Technologies, Stevens Institute of Technology, Fall 2026. Team A: Halima Younus, Jeffrey Remley, Lyne Chirimumimba, Paul Kim. Instructor: Prof. Venu Guntupalli.

PySpark on Google Cloud Dataproc profiles every Medicare Part B billing line in the country (58,673,513 lines, 2019 to 2024) against national peers, links Florida billing organizations to the Florida business registry (Sunbiz), ranks 500 Florida providers a year for review, and measures how runtime and cost change with data size and cluster size. The system flags providers for review. It never determines that fraud occurred.

The full write-up (the "why" and the "how" of each section) is in [REPORT.md](REPORT.md). The in-class deck is in [docs/](docs/).

## Repository layout

| Folder | What is in it | Report section |
|---|---|---|
| `01_silver/` | Ingestion jobs: CMS Part B, NPPES, Medicare enrollment, Sunbiz fixed-width parser, LEIE, rejects | 3 Pre-processing and ETL |
| `02_gold/gold_scores_v3.py` | Measures, peer baselines with 3-level fallback, robust z-scores, flags, dollars at risk, Florida queue, roll-ups (scoring v3.1) | 4 Solution |
| `03_matching/` | `match_entities.py` (blocking + trigram Jaccard tiers), `lsh_compare.py` and `lsh_tier_check.py` (MinHashLSH recall check) | 4 Solution |
| `04_models/` | `models.py` (GBTRegressor, GBTClassifier with CrossValidator, KMeans, GaussianMixture, lift, stability), `ablation.py` | 4 Solution, 5 Metrics |
| `05_scaling/` | `gold_scores_scaling.py` (benchmark copy of v3.1, writes only to `gold_scaling/`), Dataproc workflow templates, results | 6 Scaling |
| `06_serving/` | BigQuery view definitions (hashed provider IDs), monthly LEIE alert (Cloud Run function) | 4 Solution |
| `07_validation/` | Blind LLM public-records cross-check (sample SQL, Gemini script, review SQL) | 5 Metrics |
| `results/` | Model metrics, peer-group summary, Spark UI screenshots | 5, 6 |

## Environment

- Google Cloud project `project-db68ab09-d179-4c9d-b4c`, region `us-central1`, bucket `gs://medicare-db68ab09` (bronze, silver, gold layers), BigQuery dataset `medicare_gold`.
- Dataproc image 2.2 (Spark 3.5.3, Python 3.11). Clusters: 1 node 4 vCPU (silver); 1 master + 2 workers n2-standard-4 (gold, matching, models); n2-standard-2 workflow clusters of 2, 4 and 7 workers (scaling).
- Raw data is public and is not in this repository (about 51.5 GB). Sources and download links are below.

## Run order

Each job is submitted as a batch job. Copy the scripts to the bucket first:

```
gcloud storage cp -r 01_silver 02_gold 03_matching 04_models 05_scaling gs://medicare-db68ab09/code/jobs/
```

1. Silver: submit each script in `01_silver/` (see the header of each file for its arguments).
2. Scoring: `gcloud dataproc jobs submit pyspark gs://medicare-db68ab09/code/jobs/02_gold/gold_scores_v3.py --cluster=medicare-work --region=us-central1 -- 2019,2020,2021,2022,2023,2024 work_12vcpu_v3`
3. Matching: `03_matching/match_entities.py`, then the optional LSH checks.
4. Models: `04_models/models.py`, then `ablation.py`.
5. Load gold tables to BigQuery and create the views in `06_serving/bigquery_views/`.
6. Scaling: `gcloud dataproc workflow-templates instantiate-from-file --file=05_scaling/scale_w4.yaml --region=us-central1` (same for w2, w7). Each template creates a cluster, runs the steps and deletes the cluster.
7. LEIE alert: deploy `06_serving/leie_alert/` as a Cloud Run function with environment variables `PROJECT`, `DATASET` and `SHEET_ID`, triggered monthly by Cloud Scheduler.

## Key results

| Result | Value |
|---|---|
| Lines scored, six years | 58,673,513; paid reconciles to the CMS totals for every year |
| Expected-billing model (GBTRegressor), test 2023 to 2024 | R² 0.908 vs 0.219 specialty-median baseline |
| Exclusion classifier (GBTClassifier), test 2022 to 2023 | ROC-AUC 0.80; lift 10.4x at top 1%, but precision 0.30% |
| Registry links, Florida organizations | High 587, Medium 365, Lead 83, none 3,160; hand check High 25 of 25 |
| Scale out, six years | 3,014 s (2 workers), 1,864 s (4), 1,148 s (7): 2.63x for 3.5x cores |
| Scale up, 4 workers | about 296 s fixed + 258 s per year of data (R² 0.998) |
| Cost | about $0.30 compute per six-year run; $34.82 for the whole project |

## Data sources

1. CMS, Medicare Physician & Other Practitioners by Provider and Service, and by Provider, 2019 to 2024: https://data.cms.gov
2. CMS, NPPES NPI files and deactivated NPI report: https://download.cms.gov/nppes/NPI_Files.html
3. CMS, Medicare Fee-for-Service Public Provider Enrollment: https://data.cms.gov
4. Florida Department of State, Sunbiz quarterly corporate data: https://dos.fl.gov/sunbiz/other-services/data-downloads/quarterly-data/
5. HHS-OIG, List of Excluded Individuals/Entities (LEIE): https://oig.hhs.gov/exclusions/exclusions_list.asp

## What is deliberately not here

No raw or processed data, no provider names or NPIs, no credentials. The LLM cross-check sample (`medicare_gold.xcheck_sample`) holds provider names and stays in BigQuery; only the code that builds and reviews it is here.

## AI use

Claude (Anthropic) helped write PySpark, SQL and the Cloud Run code, read job logs and draft documents. Every number comes from a job log or query the team ran. Gemini 3 Flash was used only in the blind public-records test in `07_validation/`. No AI is used in scoring or matching.
