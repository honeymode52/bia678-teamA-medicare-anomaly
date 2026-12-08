# Author: Paul Kim
# leie-alert: monthly check of the Florida review queue against the OIG exclusion list (LEIE).
# Triggered by Cloud Scheduler. Steps:
#   1. Download OIG's full current LEIE file (UPDATED.csv).
#   2. Data-fitness checks BEFORE anything is overwritten: expected header, minimum row count.
#      A failed check stops the run and leaves last month's data in place.
#   3. Load it to BigQuery (medicare_gold.leie_current), all columns as text.
#   4. Match queued providers (2024 queue) on NPI.
#   5. New matches -> leie_alerts table + a NEW row in the review Sheet's leie_alerts tab (AppSheet emails on it).
#      Open alerts whose provider is no longer in the file (reinstated or corrected) -> CLOSED row.
#   6. Log every run to medicare_gold.leie_alert_runs (the freshness measure for monitoring).
# Test mode: ?test_npi=<a queued NPI> adds one synthetic exclusion labeled TEST. The next normal run closes it.
import os, io, datetime
import requests
import functions_framework
import google.auth
from google.cloud import bigquery
from googleapiclient.discovery import build

PROJECT = os.environ.get("PROJECT", "project-db68ab09-d179-4c9d-b4c")
DS = os.environ.get("DATASET", "medicare_gold")
SHEET_ID = os.environ["SHEET_ID"]  # the review Sheet ID is set on the Cloud Run service, not kept in code
TAB = os.environ.get("SHEET_TAB", "leie_alerts")
URL = os.environ.get("LEIE_URL", "https://oig.hhs.gov/exclusions/downloadables/UPDATED.csv")
MIN_ROWS = int(os.environ.get("MIN_ROWS", "60000"))
QUEUE_YEAR = int(os.environ.get("QUEUE_YEAR", "2024"))
COLS = ["LASTNAME", "FIRSTNAME", "MIDNAME", "BUSNAME", "GENERAL", "SPECIALTY", "UPIN", "NPI", "DOB",
        "ADDRESS", "CITY", "STATE", "ZIP", "EXCLTYPE", "EXCLDATE", "REINDATE", "WAIVERDATE", "WVRSTATE"]
T_CUR, T_ALERT, T_RUNS = f"{PROJECT}.{DS}.leie_current", f"{PROJECT}.{DS}.leie_alerts", f"{PROJECT}.{DS}.leie_alert_runs"


def ensure_tables(bq):
    bq.query(f"""
      CREATE TABLE IF NOT EXISTS `{T_ALERT}` (npi STRING, provider_id STRING, rank INT64, excltype STRING,
        excldate STRING, first_seen DATE, status STRING, closed_on DATE, is_test BOOL);
      CREATE TABLE IF NOT EXISTS `{T_RUNS}` (run_ts TIMESTAMP, ok BOOL, message STRING, file_rows INT64,
        matches INT64, new_alerts INT64, closed_alerts INT64, test_npi STRING);""").result()


def log_run(bq, ok, message, file_rows=None, matches=None, new=None, closed=None, test_npi=""):
    q = f"""INSERT INTO `{T_RUNS}` VALUES (CURRENT_TIMESTAMP(), @ok, @msg, @rows, @m, @n, @c, @t)"""
    p = [bigquery.ScalarQueryParameter("ok", "BOOL", ok), bigquery.ScalarQueryParameter("msg", "STRING", message[:1000]),
         bigquery.ScalarQueryParameter("rows", "INT64", file_rows), bigquery.ScalarQueryParameter("m", "INT64", matches),
         bigquery.ScalarQueryParameter("n", "INT64", new), bigquery.ScalarQueryParameter("c", "INT64", closed),
         bigquery.ScalarQueryParameter("t", "STRING", test_npi)]
    bq.query(q, job_config=bigquery.QueryJobConfig(query_parameters=p)).result()


def fetch_and_check():
    r = requests.get(URL, timeout=120, headers={"User-Agent": "MIS636-Group4-LEIE-check"})
    r.raise_for_status()
    body = r.content
    header = body.split(b"\n", 1)[0].decode("utf-8-sig").strip().replace('"', "").split(",")
    if [h.strip().upper() for h in header] != COLS:
        raise ValueError(f"LEIE layout changed: header is {header}")
    rows = body.count(b"\n") - 1
    if rows < MIN_ROWS:
        raise ValueError(f"LEIE file has {rows} rows, below the {MIN_ROWS} minimum: refusing to replace last month's data")
    return body, rows


def load(bq, body):
    cfg = bigquery.LoadJobConfig(schema=[bigquery.SchemaField(c, "STRING") for c in COLS], skip_leading_rows=1,
                                 source_format=bigquery.SourceFormat.CSV, allow_quoted_newlines=True,
                                 write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE)
    bq.load_table_from_file(io.BytesIO(body), T_CUR, job_config=cfg).result()


def current_matches(bq, test_npi):
    q = f"""
      WITH q AS (SELECT CAST(npi AS STRING) AS npi, CAST(rank AS INT64) AS rank
                 FROM `{PROJECT}.{DS}.fl_review_queue` WHERE yr = @yr),
      l AS (SELECT TRIM(NPI) AS npi, EXCLTYPE AS excltype, EXCLDATE AS excldate FROM `{T_CUR}`
            WHERE REGEXP_CONTAINS(TRIM(NPI), r'^[1-9][0-9]{{9}}$')
            UNION ALL
            SELECT @test_npi, 'TEST', FORMAT_DATE('%Y%m%d', CURRENT_DATE()) FROM UNNEST([1]) WHERE @test_npi != '')
      SELECT q.npi, SUBSTR(TO_HEX(SHA256(q.npi)), 1, 8) AS provider_id, q.rank, l.excltype, l.excldate,
             l.excltype = 'TEST' AS is_test
      FROM q JOIN l USING (npi)"""
    p = [bigquery.ScalarQueryParameter("yr", "INT64", QUEUE_YEAR), bigquery.ScalarQueryParameter("test_npi", "STRING", test_npi)]
    return [dict(r) for r in bq.query(q, job_config=bigquery.QueryJobConfig(query_parameters=p)).result()]


def sheet_append(rows):
    if not rows:
        return
    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/spreadsheets"])
    svc = build("sheets", "v4", credentials=creds, cache_discovery=False)
    svc.spreadsheets().values().append(spreadsheetId=SHEET_ID, range=f"{TAB}!A1", valueInputOption="RAW",
                                       insertDataOption="INSERT_ROWS", body={"values": rows}).execute()


@functions_framework.http
def run(request):
    bq = bigquery.Client(project=PROJECT)
    test_npi = (request.args.get("test_npi") or "").strip()
    try:
        ensure_tables(bq)
        body, n_rows = fetch_and_check()
        load(bq, body)
        matches = current_matches(bq, test_npi)
        known = {(r["npi"], r["excldate"]) for r in bq.query(f"SELECT npi, excldate FROM `{T_ALERT}`").result()}
        opened = {(r["npi"], r["excldate"]): dict(r) for r in
                  bq.query(f"SELECT * FROM `{T_ALERT}` WHERE status = 'OPEN'").result()}
        now_keys = {(m["npi"], m["excldate"]) for m in matches}
        new = [m for m in matches if (m["npi"], m["excldate"]) not in known]
        closed = [a for k, a in opened.items() if k not in now_keys]
        today = datetime.date.today().isoformat()
        for m in new:
            p = [bigquery.ScalarQueryParameter(k, t, m[k]) for k, t in
                 [("npi", "STRING"), ("provider_id", "STRING"), ("rank", "INT64"), ("excltype", "STRING"),
                  ("excldate", "STRING"), ("is_test", "BOOL")]]
            bq.query(f"""INSERT INTO `{T_ALERT}` VALUES (@npi, @provider_id, @rank, @excltype, @excldate,
                         CURRENT_DATE(), 'OPEN', NULL, @is_test)""",
                     job_config=bigquery.QueryJobConfig(query_parameters=p)).result()
        for a in closed:
            p = [bigquery.ScalarQueryParameter("npi", "STRING", a["npi"]),
                 bigquery.ScalarQueryParameter("d", "STRING", a["excldate"])]
            bq.query(f"""UPDATE `{T_ALERT}` SET status = 'CLOSED', closed_on = CURRENT_DATE()
                         WHERE npi = @npi AND excldate = @d""",
                     job_config=bigquery.QueryJobConfig(query_parameters=p)).result()
        # Sheet rows carry the hashed ID only, never a name or an NPI.
        rows = [[f"{m['provider_id']}-{m['excldate']}-NEW", m["provider_id"], m["rank"], m["excltype"], m["excldate"],
                 "NEW", today, "TRUE" if m["is_test"] else "FALSE"] for m in new]
        rows += [[f"{a['provider_id']}-{a['excldate']}-CLOSED", a["provider_id"], a["rank"], a["excltype"], a["excldate"],
                  "CLOSED", today, "TRUE" if a["is_test"] else "FALSE"] for a in closed]
        sheet_append(rows)
        msg = f"file_rows={n_rows} matches={len(matches)} new={len(new)} closed={len(closed)} test_npi={test_npi or '-'}"
        log_run(bq, True, msg, n_rows, len(matches), len(new), len(closed), test_npi)
        return {"ok": True, "message": msg}, 200
    except Exception as e:
        try:
            log_run(bq, False, f"{type(e).__name__}: {e}", test_npi=test_npi)
        finally:
            return {"ok": False, "message": f"{type(e).__name__}: {e}"}, 500
