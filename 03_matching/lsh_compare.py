# Author: Jeffrey Remley
# lsh_compare.py : MinHashLSH vs ZIP + uncommon-word blocking, on one ZIP3 slice of Florida.
# Question for BIA678: does Spark MLlib MinHashLSH find the same organization-to-Sunbiz pairs as the blocking
# used in match_entities.py, and at what cost?
# Both methods look for the same thing: a Florida billing organization name (legal or other name) and a Sunbiz
# entity name with trigram Jaccard >= 0.6 that share a ZIP code.
#   blocking : exact normalized name, plus same ZIP + a shared word outside the 300 most common Sunbiz words
#   lsh      : HashingTF on the trigram sets -> MinHashLSH.approxSimilarityJoin(distance <= 0.4) -> keep same-ZIP pairs
# Spark's MinHashLSH has one MinHash per table and ORs the tables (no AND banding), so a pair becomes a candidate if
# it collides in any table; for unrelated names the collision chance per table equals their Jaccard. The script counts
# that candidate work exactly (sum over buckets of rowsA * rowsB) before running each join, and skips a run above MAX_WORK.
# Env: ZIP3 (default 331), TABLES (default 1,3,5,10), MAX_WORK (default 2e9), MATCH_BASE for local tests.
import os, time
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.feature import HashingTF, MinHashLSH
from pyspark.ml.functions import vector_to_array

B = os.environ.get("MATCH_BASE", "gs://medicare-db68ab09")
S, G, R = f"{B}/silver", f"{B}/gold", f"{B}/results"
ZIP3 = os.environ.get("ZIP3", "331")
TABLES = [int(x) for x in os.environ.get("TABLES", "1,3,5,10").split(",")]
MAX_WORK = float(os.environ.get("MAX_WORK", "2e9"))
SIM, SEED = 0.6, 42
spark = SparkSession.builder.appName("lsh_compare").getOrCreate()
T0, MET = time.time(), []

def metric(method, tables, name, value):
    MET.append((ZIP3, method, int(tables), name, float(value)))
    print(f"METRIC {method} | tables={tables} | {name} = {value}", flush=True)

# same normalization as match_entities.py
SUFFIX = r"\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|PA|P A|PLLC|P L L C|LTD|LIMITED|LP|LLP|PC|P C|THE)\b"
def norm(c):
    x = F.upper(F.coalesce(c.cast("string"), F.lit("")))
    x = F.regexp_replace(x, "&", " AND ")
    x = F.regexp_replace(x, r"[^A-Z0-9 ]", " ")
    x = F.regexp_replace(x, SUFFIX, " ")
    return F.trim(F.regexp_replace(x, r"\s+", " "))
def shingles(colname):
    return F.array_distinct(F.expr(
        f"transform(sequence(1, greatest(length({colname}) - 2, 1)), i -> substring({colname}, i, 3))"))
def zip5(c):
    return F.substring(F.regexp_replace(c.cast("string"), r"[^0-9]", ""), 1, 5)
def zips(*cols):
    return F.array_distinct(F.filter(F.array(*[zip5(c) for c in cols]), lambda z: F.length(z) == 5))
in_slice = lambda arr: F.exists(arr, lambda z: z.startswith(ZIP3))
def pick(df, cands):
    low = {c.lower(): c for c in df.columns}
    return next((low[c.lower()] for c in cands if c.lower() in low), None)
def zcols(df, prim, mail):
    p = pick(df, prim)
    if p is None:
        raise SystemExit(f"MISSING ZIP column, tried {prim}; columns are {df.columns}")
    m = pick(df, mail)
    return [F.col(p)] + ([F.col(m)] if m else [])

# ---------------- inputs (not timed) ----------------
nppes = spark.read.parquet(f"{S}/nppes/").withColumn("npi", F.col("npi").cast("string"))
fl = spark.read.parquet(f"{G}/line_scores/").filter(F.col("state") == "FL").select(F.col("npi").cast("string").alias("npi")).distinct()
org = (nppes.filter(F.col("entity_type").cast("string").isin("2", "2.0")).join(fl, "npi")
       .select("npi", "org_name", zips(*zcols(nppes, ["prac_zip5", "prac_zip"], ["mail_zip5", "mail_zip"])).alias("zips"))
       .filter(in_slice(F.col("zips"))))
names = org.select("npi", F.col("org_name").alias("raw"))
try:
    oth = spark.read.parquet(f"{S}/nppes_othername/")
    c_on = pick(oth, ["other_name", "other_org_name", "provider_other_organization_name"])
except Exception:
    oth, c_on = None, None
if c_on:
    names = names.unionByName(oth.select(F.col("npi").cast("string").alias("npi"), F.col(c_on).alias("raw")).join(org.select("npi"), "npi"))
print("other-name column used:", c_on, flush=True)
A = (names.withColumn("n", norm(F.col("raw"))).filter(F.length("n") >= 3).dropDuplicates(["npi", "n"])
     .join(org.select("npi", "zips"), "npi").withColumn("sh", shingles("n"))
     .withColumn("a_id", F.monotonically_increasing_id()).cache())

sb_raw = spark.read.parquet(f"{S}/sunbiz_entity/")
sb_all = (sb_raw
          .select(F.col("doc_number").cast("string").alias("doc_number"), "corp_name",
                  zips(*zcols(sb_raw, ["prin_zip5", "prin_zip"], ["mail_zip5", "mail_zip"])).alias("sb_zips"))
          .withColumn("sn", norm(F.col("corp_name"))).filter(F.length("sn") >= 3))
# stop words: computed statewide, as close as possible to the main run (which counts over all target-ZIP entities)
stop = (sb_all.select(F.explode(F.split("sn", " ")).alias("w")).filter(F.length("w") >= 3)
        .groupBy("w").count().filter("count >= 1000").orderBy(F.desc("count")).limit(300).select("w").cache())
Bs = (sb_all.filter(in_slice(F.col("sb_zips"))).withColumn("ssh", shingles("sn"))
      .withColumn("b_id", F.monotonically_increasing_id()).cache())
n_a, n_b, n_org, n_stop = A.count(), Bs.count(), org.select("npi").distinct().count(), stop.count()
print(f"ZIP3 {ZIP3}: {n_org} organizations, {n_a} target names, {n_b} Sunbiz entities, {n_stop} stop words", flush=True)
metric("slice", 0, "organizations", n_org); metric("slice", 0, "target_names", n_a)
metric("slice", 0, "sunbiz_entities", n_b); metric("slice", 0, "all_pairs", n_a * n_b)

def pairs_key(df):
    return df.select("npi", "doc_number").distinct()

# ---------------- 1. blocking (the method in match_entities.py) ----------------
t = time.time()
exact = (A.join(Bs, A.n == Bs.sn).filter(F.arrays_overlap("zips", "sb_zips"))
         .select("npi", "doc_number", F.lit(1.0).alias("sim")))
tw = (A.select("a_id", F.explode("zips").alias("z"), F.explode(F.array_distinct(F.split("n", " "))).alias("w"))
      .filter(F.length("w") >= 3).join(F.broadcast(stop), "w", "left_anti"))
sw = (Bs.select("b_id", F.explode("sb_zips").alias("z"), F.explode(F.array_distinct(F.split("sn", " "))).alias("w"))
      .filter(F.length("w") >= 3).join(F.broadcast(stop), "w", "left_anti"))
blk_cand = tw.join(sw, ["z", "w"]).select("a_id", "b_id").distinct().cache()
n_blk_cand = blk_cand.count()
fuzzy = (blk_cand.join(A, "a_id").join(Bs, "b_id")
         .withColumn("sim", F.size(F.array_intersect("sh", "ssh")) / F.size(F.array_union("sh", "ssh")))
         .filter(F.col("sim") >= SIM).select("npi", "doc_number", "sim"))
BLK = pairs_key(exact.unionByName(fuzzy)).cache()
n_blk = BLK.count()
metric("blocking", 0, "candidate_pairs_scored", n_blk_cand)
metric("blocking", 0, "matched_pairs", n_blk)
metric("blocking", 0, "seconds", round(time.time() - t, 1))

# High/Medium links from the production run inside this slice
hm = (spark.read.parquet(f"{G}/entity_match/").filter(F.col("tier").isin("High", "Medium"))
      .select(F.col("npi").cast("string").alias("npi"), F.col("doc_number").cast("string").alias("doc_number"))
      .join(Bs.select("doc_number").distinct(), "doc_number").join(org.select("npi").distinct(), "npi").distinct().cache())
n_hm = hm.count()
metric("production", 0, "high_medium_links_in_slice", n_hm)

# ---------------- 2. MinHashLSH ----------------
tf = HashingTF(inputCol="sh", outputCol="v", numFeatures=1 << 18, binary=True)
Av = tf.transform(A).select("a_id", "npi", "zips", "v").cache()
Bv = tf.transform(Bs.withColumnRenamed("ssh", "sh")).select("b_id", "doc_number", "sb_zips", "v").cache()
Av.count(); Bv.count()

for k in TABLES:
    model = MinHashLSH(inputCol="v", outputCol="h", numHashTables=k, seed=SEED).fit(Av)
    t = time.time()
    # exact candidate work = sum over (table, bucket) of rowsA * rowsB, what approxSimilarityJoin must score
    ha = model.transform(Av).select(F.posexplode("h").alias("tbl", "hv")).withColumn("hv", vector_to_array("hv")[0])
    hb = model.transform(Bv).select(F.posexplode("h").alias("tbl", "hv")).withColumn("hv", vector_to_array("hv")[0])
    work = (ha.groupBy("tbl", "hv").agg(F.count("*").alias("na"))
            .join(hb.groupBy("tbl", "hv").agg(F.count("*").alias("nb")), ["tbl", "hv"])
            .agg(F.sum(F.col("na") * F.col("nb"))).first()[0] or 0)
    metric("lsh", k, "candidate_pairs_scored", work)
    metric("lsh", k, "count_seconds", round(time.time() - t, 1))
    if work > MAX_WORK:
        print(f"SKIP tables={k}: {work:.3g} candidate pairs > MAX_WORK {MAX_WORK:.3g}", flush=True)
        metric("lsh", k, "skipped", 1)
        continue
    t = time.time()
    j = model.approxSimilarityJoin(Av, Bv, 1 - SIM + 1e-9, distCol="dist")
    j = j.select(F.col("datasetA.npi").alias("npi"), F.col("datasetB.doc_number").alias("doc_number"),
                 F.col("datasetA.zips").alias("zips"), F.col("datasetB.sb_zips").alias("sb_zips"), "dist")
    j = j.cache()
    n_any_zip = j.select("npi", "doc_number").distinct().count()
    L = pairs_key(j.filter(F.arrays_overlap("zips", "sb_zips"))).cache()
    n_l = L.count()
    secs = round(time.time() - t, 1)
    both = L.join(BLK, ["npi", "doc_number"]).count()
    metric("lsh", k, "pairs_any_zip", n_any_zip)
    metric("lsh", k, "matched_pairs", n_l)
    metric("lsh", k, "seconds", secs)
    metric("lsh", k, "recall_of_blocking", both / n_blk if n_blk else 0.0)
    metric("lsh", k, "lsh_only_pairs", n_l - both)
    metric("lsh", k, "recall_of_high_medium", (L.join(hm, ["npi", "doc_number"]).count() / n_hm) if n_hm else 0.0)
    if k == max(TABLES):
        # pairs LSH found that blocking missed: names only, for eyeballing what blocking loses
        (L.join(BLK, ["npi", "doc_number"], "left_anti")
          .join(A.select("npi", F.col("raw").alias("nppes_name")), "npi")
          .join(Bs.select("doc_number", "corp_name"), "doc_number")
          .orderBy(F.rand(SEED)).limit(50)
          .coalesce(1).write.mode("overwrite").option("header", True).csv(f"{R}/lsh_compare_sample/"))
    j.unpersist(); L.unpersist()

metric("all", 0, "total_wall", round(time.time() - T0, 1))
(spark.createDataFrame(MET, "zip3 string, method string, tables int, metric string, value double")
      .withColumn("run_ts", F.current_timestamp())
      .coalesce(1).write.mode("append").option("header", True).csv(f"{R}/lsh_compare/"))
