# Author: Jeffrey Remley
# match_entities.py : link Florida billing organizations (NPPES) to Florida Sunbiz entities.
# Tiers (A1 design):
#   High   = names similar (trigram Jaccard >= 0.6) + shared ZIP + NPPES authorized official is a Sunbiz officer
#   Medium = names very similar (Jaccard >= 0.8) + shared ZIP, no officer match
#   Lead   = the authorized official (or a queued individual provider) is an officer of a Sunbiz entity
#            in the same ZIP, with no name match. A relationship lead, never a match.
# Candidate pairs: exact normalized name, plus blocking on (ZIP, shared uncommon word).
import os, time
from pyspark.sql import SparkSession, functions as F, Window

B = os.environ.get("MATCH_BASE", "gs://medicare-db68ab09")  # override only for local testing
S, G, R = f"{B}/silver", f"{B}/gold", f"{B}/results"
spark = SparkSession.builder.appName("match_entities").getOrCreate()
SKEW = spark.conf.get("spark.sql.adaptive.skewJoin.enabled", "true")
print(f"=== AQE enabled: {spark.conf.get('spark.sql.adaptive.enabled', 'true')} | skew join: {SKEW} ===", flush=True)

TIMES = []
T_START = time.time()
def step(name, fn):
    t = time.time()
    out = fn()
    dt = round(time.time() - t, 1)
    TIMES.append((name, dt))
    print(f"DONE {name}: {dt} s", flush=True)
    return out

def read(*paths, required=True):
    for p in paths:
        try:
            return spark.read.parquet(p)
        except Exception:
            pass
    if required:
        raise SystemExit(f"MISSING: none of these paths exist: {paths}")
    return None

def pick(df, label, cands, required=True):
    low = {c.lower(): c for c in df.columns}
    for c in cands:
        if c.lower() in low:
            return low[c.lower()]
    if required:
        raise SystemExit(f"[{label}] none of {cands} found. Columns are: {df.columns}")
    return None

SUFFIX = r"\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|PA|P A|PLLC|P L L C|LTD|LIMITED|LP|LLP|PC|P C|THE)\b"
PERSON_STOP = r"\b(JR|SR|II|III|IV|MD|DO|DR|PHD|ARNP|APRN|NP|PA|RN|DPM|DDS|DMD|OD|MR|MRS|MS)\b"

def norm(c):
    x = F.upper(F.coalesce(c.cast("string"), F.lit("")))
    x = F.regexp_replace(x, "&", " AND ")
    x = F.regexp_replace(x, r"[^A-Z0-9 ]", " ")
    x = F.regexp_replace(x, SUFFIX, " ")
    return F.trim(F.regexp_replace(x, r"\s+", " "))

def pnorm(c):
    x = F.upper(F.coalesce(c.cast("string"), F.lit("")))
    x = F.regexp_replace(x, r"[^A-Z ]", " ")
    x = F.regexp_replace(x, PERSON_STOP, " ")
    return F.trim(F.regexp_replace(x, r"\s+", " "))

def shingles(colname):
    return F.array_distinct(F.expr(
        f"transform(sequence(1, greatest(length({colname}) - 2, 1)), i -> substring({colname}, i, 3))"))

def zip5(c):
    return F.substring(F.regexp_replace(c.cast("string"), r"[^0-9]", ""), 1, 5)

def zips(*cols):
    arr = F.array(*[zip5(c) for c in cols])
    return F.array_distinct(F.filter(arr, lambda z: F.length(z) == 5))

def person_keys(c, full=False):
    # Sunbiz name order varies, so build keys for both "LAST FIRST" and "FIRST LAST".
    # full=False: LAST + first initial (used only for the High check, where the entity is already pinned).
    # full=True:  LAST_FIRSTNAME (used for Leads, where an initial collides on common surnames).
    tok = F.filter(F.split(pnorm(c), " "), lambda t: F.length(t) > 1)
    first = (lambda x: x) if full else (lambda x: F.substring(x, 1, 1))
    sep = F.lit("_" if full else "")
    k1 = F.when(F.size(tok) >= 2, F.concat(F.element_at(tok, 1), sep, first(F.element_at(tok, 2))))
    k2 = F.when(F.size(tok) >= 2, F.concat(F.element_at(tok, -1), sep, first(F.element_at(tok, 1))))
    return F.array_distinct(F.filter(F.array(k1, k2), lambda k: k.isNotNull()))

def one_key(last_c, first_c, full=False):
    last_tok = F.element_at(F.split(pnorm(last_c), " "), 1)
    first_tok = F.element_at(F.split(pnorm(first_c), " "), 1)
    if full:
        return F.when((F.length(last_tok) > 1) & (F.length(first_tok) > 1), F.concat(last_tok, F.lit("_"), first_tok))
    first_i = F.substring(first_tok, 1, 1)
    return F.when((F.length(last_tok) > 1) & (F.length(first_i) == 1), F.concat(last_tok, first_i))

# ---------------- 1. Targets: Florida organizations that billed Part B ----------------
nppes = read(f"{S}/nppes/")
c_npi = pick(nppes, "nppes", ["npi"])
c_ent = pick(nppes, "nppes", ["entity_type", "entity_type_code", "entity type code"])
c_org = pick(nppes, "nppes", ["org_name", "provider_organization_name", "provider_organization_name_legal_business_name",
                              "provider organization name (legal business name)"])
c_pzip = pick(nppes, "nppes", ["prac_zip5", "prac_zip", "practice_zip5", "practice_zip",
                               "provider business practice location address postal code"])
c_mzip = pick(nppes, "nppes", ["mail_zip5", "mail_zip", "mailing_zip5", "mailing_zip",
                               "provider business mailing address postal code"], required=False)
c_aol = pick(nppes, "nppes", ["ao_last", "ao_last_name", "auth_last", "auth_official_last", "authorized_official_last_name",
                              "authorized official last name"])
c_aof = pick(nppes, "nppes", ["ao_first", "ao_first_name", "auth_first", "auth_official_first", "authorized_official_first_name",
                              "authorized official first name"])
c_plast = pick(nppes, "nppes", ["prov_last", "last_name", "provider_last_name", "provider_last_name_legal_name",
                                "provider last name (legal name)"], required=False)
c_pfirst = pick(nppes, "nppes", ["prov_first", "first_name", "provider_first_name", "provider first name"], required=False)
print("NPPES columns used:", c_npi, c_ent, c_org, c_pzip, c_mzip, c_aol, c_aof, c_plast, c_pfirst, flush=True)

nppes = nppes.withColumn("npi", F.col(c_npi).cast("string"))
zip_cols = [F.col(c_pzip)] + ([F.col(c_mzip)] if c_mzip else [])

def build_targets():
    fl_billers = (read(f"{G}/line_scores/").filter(F.col("state") == "FL")
                  .select(F.col("npi").cast("string").alias("npi")).distinct())
    org = (nppes.filter(F.col(c_ent).cast("string").isin("2", "2.0")).join(fl_billers, "npi")
           .select("npi", F.col(c_org).alias("org_name"), zip5(F.col(c_pzip)).alias("prac_zip5"),
                   zips(*zip_cols).alias("zips"),
                   F.concat_ws(" ", F.col(c_aof), F.col(c_aol)).alias("ao_name"),
                   one_key(F.col(c_aol), F.col(c_aof)).alias("ao_key"),
                   one_key(F.col(c_aol), F.col(c_aof), full=True).alias("ao_key_full")))
    names = org.select("npi", F.lit("legal").alias("name_src"), F.col("org_name").alias("raw_name"))
    oth = read(f"{S}/nppes_othername/", required=False)
    if oth is not None:
        c_onpi = pick(oth, "othername", ["npi"])
        c_oname = pick(oth, "othername", ["other_name", "other_org_name", "provider_other_organization_name",
                                          "provider other organization name"], required=False)
        if c_oname:
            names = names.unionByName(
                oth.select(F.col(c_onpi).cast("string").alias("npi"), F.lit("other").alias("name_src"),
                           F.col(c_oname).alias("raw_name")).join(org.select("npi"), "npi"))
    t = (names.withColumn("n", norm(F.col("raw_name"))).filter(F.length("n") >= 3)
         .dropDuplicates(["npi", "n"])
         .join(org, "npi")
         .withColumn("sh", shingles("n")))
    return org.cache(), t.cache()

org, T = step("targets", build_targets)
print(f"Florida billing organizations: {org.count()} | target names (legal + other): {T.count()}", flush=True)

# ---------------- 2. Sunbiz entities and officers ----------------
sb = read(f"{S}/sunbiz_entity/")
c_doc = pick(sb, "sunbiz", ["doc_number", "document_number", "cor_number"])
c_name = pick(sb, "sunbiz", ["corp_name", "cor_name", "name"])
c_stat = pick(sb, "sunbiz", ["status", "cor_status"])
c_ftype = pick(sb, "sunbiz", ["filing_type", "cor_filing_type"], required=False)
c_sbpz = pick(sb, "sunbiz", ["prin_zip5", "prin_zip", "principal_zip5", "principal_zip"])
c_sbmz = pick(sb, "sunbiz", ["mail_zip5", "mail_zip", "mailing_zip5", "mailing_zip"], required=False)
c_ra = pick(sb, "sunbiz", ["ra_name", "registered_agent_name", "agent_name"], required=False)
print("Sunbiz columns used:", c_doc, c_name, c_stat, c_ftype, c_sbpz, c_sbmz, c_ra, flush=True)
sb_zip_cols = [F.col(c_sbpz)] + ([F.col(c_sbmz)] if c_sbmz else [])

def build_sunbiz():
    s = sb.select(F.col(c_doc).cast("string").alias("doc_number"), F.col(c_name).alias("corp_name"),
                  F.col(c_stat).alias("sb_status"),
                  (F.col(c_ftype) if c_ftype else F.lit(None).cast("string")).alias("filing_type"),
                  (F.col(c_ra) if c_ra else F.lit(None).cast("string")).alias("ra_name"),
                  zips(*sb_zip_cols).alias("sb_zips"))
    tz = T.select(F.explode("zips").alias("z")).distinct()
    keep = s.select("doc_number", F.explode("sb_zips").alias("z")).join(F.broadcast(tz), "z").select("doc_number").distinct()
    sz = (s.join(keep, "doc_number").withColumn("n", norm(F.col("corp_name"))).filter(F.length("n") >= 3)
          .withColumn("sh", shingles("n")))
    return s, sz.cache()

SB_ALL, SBZ = step("sunbiz_prepare", build_sunbiz)
print(f"Sunbiz entities sharing a ZIP with a target: {SBZ.count()}", flush=True)

off = read(f"{S}/sunbiz_officer/", f"{S}/sunbiz_officers/")
c_odoc = pick(off, "officer", ["doc_number", "document_number"])
c_oname = pick(off, "officer", ["name", "off_name", "officer_name"])
c_otype = pick(off, "officer", ["type", "off_type", "officer_type"], required=False)
c_otitle = pick(off, "officer", ["title", "off_title", "officer_title"], required=False)
print("Officer columns used:", c_odoc, c_oname, c_otype, c_otitle, flush=True)

def build_officers():
    o = off
    if c_otype:
        o = o.filter(F.col(c_otype).isNull() | (F.upper(F.col(c_otype)) != "C"))  # drop corporate officers
    base = o.select(F.col(c_odoc).cast("string").alias("doc_number"), F.col(c_oname).alias("officer_name"),
                    (F.col(c_otitle) if c_otitle else F.lit(None).cast("string")).alias("officer_title"))
    ini = (base.withColumn("pkey", F.explode(person_keys(F.col("officer_name"))))
           .dropDuplicates(["doc_number", "pkey"]).cache())
    full = (base.withColumn("pkey", F.explode(person_keys(F.col("officer_name"), full=True)))
            .dropDuplicates(["doc_number", "pkey"]).cache())
    return ini, full

OFF, OFFF = step("officers_prepare", build_officers)

# ---------------- 3. Candidate pairs ----------------
def build_candidates():
    t = T.select("npi", "name_src", "raw_name", "n", "sh", "zips")
    s = SBZ.select("doc_number", F.col("n").alias("sn"), F.col("sh").alias("ssh"), "sb_zips")
    exact = (t.join(s, t.n == s.sn).filter(F.arrays_overlap("zips", "sb_zips"))
             .select("npi", "name_src", "raw_name", "doc_number", F.lit(1.0).alias("name_sim"), F.lit("exact_name").alias("method")))
    # blocking: same ZIP and a shared uncommon word (top 300 most common Sunbiz words are ignored)
    stop = (SBZ.select(F.explode(F.split("n", " ")).alias("w")).filter(F.length("w") >= 3)
            .groupBy("w").count().filter("count >= 1000").orderBy(F.desc("count")).limit(300).select("w"))
    tw = (t.select("npi", "n", F.explode("zips").alias("z"), F.explode(F.array_distinct(F.split("n", " "))).alias("w"))
          .filter(F.length("w") >= 3).join(F.broadcast(stop), "w", "left_anti"))
    sw = (SBZ.select("doc_number", F.explode("sb_zips").alias("z"), F.explode(F.array_distinct(F.split("n", " "))).alias("w"))
          .filter(F.length("w") >= 3).join(F.broadcast(stop), "w", "left_anti"))
    blk = tw.join(sw, ["z", "w"]).select("npi", "n", "doc_number").distinct()
    fuzzy = (blk.join(t, ["npi", "n"]).join(s, "doc_number")
             .withColumn("name_sim", F.size(F.array_intersect("sh", "ssh")) / F.size(F.array_union("sh", "ssh")))
             .filter(F.col("name_sim") >= 0.6)
             .select("npi", "name_src", "raw_name", "doc_number", "name_sim", F.lit("zip_word_block").alias("method")))
    w = Window.partitionBy("npi", "doc_number").orderBy(F.desc("name_sim"))
    return (exact.unionByName(fuzzy).withColumn("r", F.row_number().over(w)).filter("r = 1").drop("r").cache())

CAND = step("candidates", build_candidates)
print(f"Candidate pairs (name + ZIP, Jaccard >= 0.6): {CAND.count()}", flush=True)

# ---------------- 4. Officer check, tiers, leads ----------------
def build_matches():
    ao = org.select("npi", "ao_key", "ao_name")
    offm = (CAND.join(ao, "npi")
            .join(OFF.select("doc_number", F.col("pkey").alias("ao_key"), "officer_name", "officer_title"),
                  ["doc_number", "ao_key"], "left")
            .groupBy("npi", "doc_number", "name_src", "raw_name", "name_sim", "method")
            .agg(F.max(F.col("officer_name").isNotNull().cast("int")).alias("officer_match"),
                 F.first("officer_name", ignorenulls=True).alias("officer_name"),
                 F.first("officer_title", ignorenulls=True).alias("officer_title")))
    tiered = (offm.withColumn("tier", F.when((F.col("officer_match") == 1) & (F.col("name_sim") >= 0.6), "High")
                                     .when(F.col("name_sim") >= 0.8, "Medium"))
              .filter(F.col("tier").isNotNull()))
    # Lead: the authorized official is an officer of another entity in the same ZIP (no name match)
    lead = (org.filter(F.col("ao_key_full").isNotNull()).select("npi", "zips", "ao_key_full")
            .join(OFFF.select("doc_number", F.col("pkey").alias("ao_key_full"), "officer_name", "officer_title"), "ao_key_full")
            .join(SB_ALL.select("doc_number", "sb_zips"), "doc_number")
            .filter(F.arrays_overlap("zips", "sb_zips"))
            .join(tiered.select("npi", "doc_number"), ["npi", "doc_number"], "left_anti")
            .select("npi", "doc_number", F.lit("authorized_official_is_officer").alias("method"),
                    F.lit(None).cast("string").alias("name_src"), F.lit(None).cast("string").alias("raw_name"),
                    F.lit(None).cast("double").alias("name_sim"), F.lit(1).alias("officer_match"),
                    "officer_name", "officer_title", F.lit("Lead").alias("tier")))
    parts = [tiered, lead]
    # Lead: a queued individual provider is an officer of an entity in their ZIP (owner-operator link)
    if c_plast and c_pfirst:
        q = read(f"{G}/fl_review_queue/").select(F.col("npi").cast("string").alias("npi")).distinct()
        ind = (nppes.filter(F.col(c_ent).cast("string").isin("1", "1.0")).join(q, "npi")
               .select("npi", zips(*zip_cols).alias("zips"), one_key(F.col(c_plast), F.col(c_pfirst), full=True).alias("pk"))
               .filter(F.col("pk").isNotNull()))
        parts.append(ind.join(OFFF.select("doc_number", F.col("pkey").alias("pk"), "officer_name", "officer_title"), "pk")
                     .join(SB_ALL.select("doc_number", "sb_zips"), "doc_number")
                     .filter(F.arrays_overlap("zips", "sb_zips"))
                     .select("npi", "doc_number", F.lit("provider_is_officer").alias("method"),
                             F.lit(None).cast("string").alias("name_src"), F.lit(None).cast("string").alias("raw_name"),
                             F.lit(None).cast("double").alias("name_sim"), F.lit(1).alias("officer_match"),
                             "officer_name", "officer_title", F.lit("Lead").alias("tier")))
    allm = parts[0]
    for p in parts[1:]:
        allm = allm.unionByName(p)
    allm = (allm.join(SB_ALL.select("doc_number", "corp_name", "sb_status", "filing_type", "ra_name", "sb_zips"), "doc_number")
            .withColumn("tier_order", F.when(F.col("tier") == "High", 1).when(F.col("tier") == "Medium", 2).otherwise(3)))
    w = Window.partitionBy("npi").orderBy("tier_order", F.desc_nulls_last("name_sim"),
                                          F.when(F.upper(F.col("sb_status")) == "A", 0).otherwise(1), "doc_number")
    allm = (allm.withColumn("matches_for_method", F.count(F.lit(1)).over(Window.partitionBy("npi", "method")))
            .withColumn("rank_in_npi", F.row_number().over(w)).filter("rank_in_npi <= 5"))
    info = nppes.select("npi", F.col(c_org).alias("nppes_org_name"), zip5(F.col(c_pzip)).alias("prac_zip5"),
                        F.concat_ws(" ", F.col(c_aof), F.col(c_aol)).alias("ao_name"),
                        (F.concat_ws(" ", F.col(c_pfirst), F.col(c_plast)) if c_plast and c_pfirst else F.lit(None).cast("string")).alias("provider_name"),
                        F.col(c_ent).cast("string").alias("entity_type"))
    return (allm.join(info, "npi", "left")
            .withColumn("sb_zips", F.concat_ws(" ", "sb_zips")).drop("tier_order"))

M = step("tiers_and_leads", build_matches)
step("write_matches", lambda: M.write.mode("overwrite").parquet(f"{G}/entity_match/"))
M = spark.read.parquet(f"{G}/entity_match/").cache()

# ---------------- 5. Summary ----------------
n_org = org.count()
best = M.filter("rank_in_npi = 1")
print("=== BEST LINK PER FLORIDA BILLING ORGANIZATION ===", flush=True)
best.filter("entity_type IN ('2','2.0')").groupBy("tier").count().orderBy("tier").show()
print(f"Florida billing organizations: {n_org}", flush=True)
print("=== SUNBIZ STATUS OF BEST HIGH/MEDIUM LINKS ===", flush=True)
best.filter("tier IN ('High','Medium')").groupBy("tier", "sb_status").count().orderBy("tier", "sb_status").show()
print("=== LINKS BY METHOD (all ranks) ===", flush=True)
M.groupBy("tier", "method").count().orderBy("tier", "method").show(truncate=False)
q = read(f"{G}/fl_review_queue/").select(F.col("npi").cast("string").alias("npi"), "yr").distinct()
qe = q.join(nppes.select("npi", F.col(c_ent).cast("string").alias("et")), "npi", "left")
print("=== QUEUE COVERAGE (2023 and 2024) ===", flush=True)
(qe.join(best.select("npi", "tier"), "npi", "left")
   .groupBy("yr", F.when(F.col("et").isin("2", "2.0"), "organization").otherwise("individual").alias("kind"),
            F.coalesce("tier", F.lit("no link")).alias("best_tier"))
   .count().orderBy("yr", "kind", "best_tier").show(40, truncate=False))

# ---------------- 6. Hand-check sample: 25 High, 15 Medium, 10 Lead ----------------
def sample():
    b = best.filter("entity_type IN ('2','2.0') OR method = 'provider_is_officer'")
    parts = []
    for tier, k in [("High", 25), ("Medium", 15), ("Lead", 10)]:
        parts.append(b.filter(F.col("tier") == tier).orderBy(F.rand(42)).limit(k))
    s = parts[0].unionByName(parts[1]).unionByName(parts[2])
    out = s.select("tier", "method", "npi", "nppes_org_name", "provider_name", "ao_name", "prac_zip5",
                   "doc_number", "corp_name", "sb_status", "sb_zips", "officer_name", "officer_title",
                   F.round("name_sim", 3).alias("name_sim"), "matches_for_method",
                   F.concat(F.lit("https://npiregistry.cms.hhs.gov/provider-view/"), F.col("npi")).alias("npi_registry_url"),
                   F.lit("").alias("same_business_Y_N"), F.lit("").alias("notes"))
    out.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{R}/match_sample/")
    return out.count()

n_s = step("hand_check_sample", sample)
print(f"Hand-check sample rows: {n_s}", flush=True)

TIMES.append(("total_wall", round(time.time() - T_START, 1)))
st = spark.createDataFrame([(n, float(s), SKEW) for n, s in TIMES], "stage string, seconds double, skew_join string")
st.withColumn("run_ts", F.current_timestamp()).write.mode("append").parquet(f"{R}/stage_times_match/")
print("=== STAGE TIMES (seconds) ===", TIMES, flush=True)
