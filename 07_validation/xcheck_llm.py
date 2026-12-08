# Author: Paul Kim
# xcheck_llm.py : look up each sampled provider in public enforcement records with Gemini + Google Search grounding.
# Run in Cloud Shell. Reads medicare_gold.xcheck_sample, writes medicare_gold.xcheck_results (appends; skips rows already done).
# The model never sees which group a provider is in. Its answer is a LEAD for a person to verify, never a finding:
# every non-NONE_FOUND result must be opened and checked by hand before it counts.
import os, re, json, time, datetime
from google import genai
from google.genai import types
from google.cloud import bigquery

PROJECT = "project-db68ab09-d179-4c9d-b4c"
LOCATION = os.environ.get("LOCATION", "global")
# Nov 30: gemini-2.5-flash and gemini-3-flash return 404 in this project; gemini-3-flash-preview works (rows 1 to 40 used it).
# Keep one model for the whole run so results are comparable.
MODEL = os.environ.get("MODEL", "gemini-3-flash-preview")
TIMEOUT_MS = int(os.environ.get("TIMEOUT_MS", "120000"))  # one grounded call hung with no timeout on Nov 30
SAMPLE, RESULTS = f"{PROJECT}.medicare_gold.xcheck_sample", f"{PROJECT}.medicare_gold.xcheck_results"
STATUSES = ["NONE_FOUND", "CONVICTED_OR_PLEADED", "CHARGED", "CIVIL_SETTLEMENT", "EXCLUDED", "LICENSE_ACTION",
            "OTHER_ADVERSE", "AMBIGUOUS_IDENTITY"]

PROMPT = """You are checking public records about one Medicare provider for a research project.
Provider: {name}
Type: {ptype}; specialty: {spec}
Location: {city}, Florida
NPI: {npi}

Search public sources for enforcement or disciplinary records about THIS provider: U.S. Department of Justice press releases,
HHS-OIG enforcement actions and the exclusion list, Florida Medicaid Fraud Control Unit or Attorney General releases,
Florida Department of Health license discipline, and court records reported by reputable news outlets.
Count a record only if the name AND the city, or the NPI, match. If you find only a different person or business with a
similar name, say AMBIGUOUS_IDENTITY. Do not guess. Do not infer wrongdoing from billing volume or specialty.

Answer with ONLY one JSON object, no other text:
{{"status": one of {statuses},
  "event_year": the year of the record or null,
  "summary": "one sentence on what the record says, or 'No public enforcement record found.'",
  "identity_evidence": "how you know the record is about this provider (name + city, or NPI), or null",
  "source_urls": ["the pages that support the answer"]}}"""

client = genai.Client(vertexai=True, project=PROJECT, location=LOCATION,
                      http_options=types.HttpOptions(timeout=TIMEOUT_MS))
bq = bigquery.Client(project=PROJECT)


def check_setup():
    # Fail loudly on credentials instead of reporting the model as "not available".
    try:
        client.models.generate_content(model=MODEL, contents="Reply with the word ok.")
    except Exception as e:
        msg = str(e)
        if "metadata server" in msg or "credentials" in msg.lower() or "401" in msg or "403" in msg:
            raise SystemExit(f"Credential problem, not a model problem: {msg[:200]}\n"
                             "Fix: run  gcloud auth application-default login  in Cloud Shell, or restart Cloud Shell.")
        raise SystemExit(f"Model {MODEL} failed in {LOCATION}: {msg[:200]}")
    print(f"Using model {MODEL} in {LOCATION}", flush=True)


def parse(text):
    m = re.search(r"\{.*\}", text or "", re.S)
    if not m:
        return None
    try:
        d = json.loads(m.group(0))
    except json.JSONDecodeError:
        return None
    if d.get("status") not in STATUSES:
        d["status"] = "UNPARSED:" + str(d.get("status"))
    return d


def ask(model, row):
    prompt = PROMPT.format(name=row["provider_name"], ptype=row["provider_type"], spec=row["spec"], city=row["city"],
                           npi=row["npi"], statuses=", ".join(STATUSES))
    cfg = types.GenerateContentConfig(tools=[types.Tool(google_search=types.GoogleSearch())], temperature=0)
    r = None
    for attempt in range(1):
        try:
            r = client.models.generate_content(model=model, contents=prompt, config=cfg)
            break
        except Exception as e:
            wait = 0
            print(f"  attempt {attempt + 1} failed ({str(e)[:100]}); retry in {wait}s", flush=True)
            time.sleep(wait)
    if r is None:
        return None  # not written, so the next run picks this provider up again
    text = r.text or ""
    grounded, queries = [], []
    try:
        gm = r.candidates[0].grounding_metadata
        grounded = [c.web.uri for c in (gm.grounding_chunks or []) if c.web and c.web.uri]
        queries = list(gm.web_search_queries or [])
    except Exception:
        pass
    d = parse(text) or {}
    return {
        "blind_id": row["blind_id"], "model": model, "checked_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "status": d.get("status", "UNPARSED"), "event_year": str(d.get("event_year")) if d.get("event_year") else None,
        "summary": d.get("summary"), "identity_evidence": d.get("identity_evidence"),
        "source_urls": json.dumps(d.get("source_urls") or []), "grounding_urls": json.dumps(grounded),
        "search_queries": json.dumps(queries), "raw_text": text[:8000],
    }


def main():
    check_setup()
    bq.query(f"""CREATE TABLE IF NOT EXISTS `{RESULTS}` (blind_id INT64, model STRING, checked_at STRING, status STRING,
                 event_year STRING, summary STRING, identity_evidence STRING, source_urls STRING, grounding_urls STRING,
                 search_queries STRING, raw_text STRING)""").result()
    rows = [dict(r) for r in bq.query(f"""
        SELECT s.blind_id, s.npi, s.provider_name, s.provider_type, s.spec, s.city FROM `{SAMPLE}` s
        WHERE s.blind_id NOT IN (SELECT blind_id FROM `{RESULTS}`) AND s.blind_id NOT IN ({os.environ.get("SKIP_IDS", "0")}) ORDER BY s.blind_id""").result()]
    print(f"{len(rows)} providers to check", flush=True)
    skipped = 0
    for i, row in enumerate(rows, 1):
        res = ask(MODEL, row)
        if res is None:
            skipped += 1
            print(f"{i}/{len(rows)} blind_id={row['blind_id']} SKIPPED after 1 attempt", flush=True)
            continue
        # Write every row as soon as it is done, so an interrupted run loses nothing.
        bq.load_table_from_json([res], RESULTS, job_config=bigquery.LoadJobConfig(
            write_disposition="WRITE_APPEND")).result()
        print(f"{i}/{len(rows)} blind_id={row['blind_id']} status={res['status']}", flush=True)
        time.sleep(1)
    print(f"done; skipped {skipped} (rerun the script to retry them)", flush=True)


if __name__ == "__main__":
    main()
