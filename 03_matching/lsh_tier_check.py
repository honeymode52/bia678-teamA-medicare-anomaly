# Author: Jeffrey Remley
# lsh_tier_check.py : do the pairs that only MinHashLSH finds pass the production tier rules?
# For each ZIP3 slice: blocking pairs (as in match_entities.py) vs MinHashLSH pairs (5 tables, Jaccard >= 0.6,
# shared ZIP). The pairs LSH finds and blocking misses are then tiered exactly like production:
#   High = Jaccard >= 0.6 + shared ZIP + authorized official is a Sunbiz officer (last name + first initial)
#   Medium = Jaccard >= 0.8 + shared ZIP; anything else = below_tier (would never become a link)
# and compared with the production best link for that NPI.
# Usage: lsh_tier_check.py 331      (one ZIP3)    |    lsh_tier_check.py FL    (every Florida target ZIP3)
import os, sys, time
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.feature import HashingTF, MinHashLSH

B = os.environ.get("MATCH_BASE", "gs://medicare-db68ab09")
S, G, R = f"{B}/silver", f"{B}/gold", f"{B}/results"
ARG = sys.argv[1] if len(sys.argv) > 1 else "331"
TABLES, SIM, SEED = 5, 0.6, 42
spark = SparkSession.builder.appName("lsh_tier_check").getOrCreate()
T0 = time.time()
TMP = f"{R}/lsh_only_tmp/"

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
    return F.array_distinct(F.filter(F.array(*[zip5(c) for c in cols]), lambda z: F.length(z) == 5))
def pick(df, cands):
    low = {c.lower(): c for c in df.columns}
    return next((low[c.lower()] for c in cands if c.lower() in low), None)
def zcols(df, prim, mail):
    p, m = pick(df, prim), pick(df, mail)
    if p is None:
        raise SystemExit(f"MISSING ZIP column, tried {prim}; columns are {df.columns}")
    return [F.col(p)] + ([F.col(m)] if m else [])
def person_keys(c):  # LAST + first initial, both name orders (same as the High check in match_entities.py)
    tok = F.filter(F.split(pnorm(c), " "), lambda t: F.length(t) > 1)
    k1 = F.when(F.size(tok) >= 2, F.concat(F.element_at(tok, 1), F.substring(F.element_at(tok, 2), 1, 1)))
    k2 = F.when(F.size(tok) >= 2, F.concat(F.element_at(tok, -1), F.substring(F.element_at(tok, 1), 1, 1)))
    return F.array_distinct(F.filter(F.array(k1, k2), lambda k: k.isNotNull()))
def one_key(last_c, first_c):
    l = F.element_at(F.split(pnorm(last_c), " "), 1)
    f = F.substring(F.element_at(F.split(pnorm(first_c), " "), 1), 1, 1)
    return F.when((F.length(l) > 1) & (F.length(f) == 1), F.concat(l, f))
jac = lambda a, b: F.size(F.array_intersect(a, b)) / F.size(F.array_union(a, b))

# ---------------- inputs ----------------
nppes = spark.read.parquet(f"{S}/nppes/").withColumn("npi", F.col("npi").cast("string"))
c_aol, c_aof = pick(nppes, ["ao_last", "ao_last_name"]), pick(nppes, ["ao_first", "ao_first_name"])
fl = spark.read.parquet(f"{G}/line_scores/").filter(F.col("state") == "FL").select(F.col("npi").cast("string").alias("npi")).distinct()
org = (nppes.filter(F.col("entity_type").cast("string").isin("2", "2.0")).join(fl, "npi")
       .select("npi", "org_name", zips(*zcols(nppes, ["prac_zip5", "prac_zip"], ["mail_zip5", "mail_zip"])).alias("zips"),
               one_key(F.col(c_aol), F.col(c_aof)).alias("ao_key")).cache())
names = org.select("npi", F.col("org_name").alias("raw"))
try:
    oth = spark.read.parquet(f"{S}/nppes_othername/")
    c_on = pick(oth, ["other_name", "other_org_name", "provider_other_organization_name"])
except Exception:
    oth, c_on = None, None
if c_on:
    names = names.unionByName(oth.select(F.col("npi").cast("string").alias("npi"), F.col(c_on).alias("raw")).join(org.select("npi"), "npi"))
A_all = (names.withColumn("n", norm(F.col("raw"))).filter(F.length("n") >= 3).dropDuplicates(["npi", "n"])
         .join(org.select("npi", "zips"), "npi").withColumn("sh", shingles("n"))
         .withColumn("a_id", F.monotonically_increasing_id()).cache())
sb_raw = spark.read.parquet(f"{S}/sunbiz_entity/")
sb_all = (sb_raw.select(F.col("doc_number").cast("string").alias("doc_number"), "corp_name",
                        zips(*zcols(sb_raw, ["prin_zip5", "prin_zip"], ["mail_zip5", "mail_zip"])).alias("sb_zips"))
          .withColumn("sn", norm(F.col("corp_name"))).filter(F.length("sn") >= 3))
stop = (sb_all.select(F.explode(F.split("sn", " ")).alias("w")).filter(F.length("w") >= 3)
        .groupBy("w").count().filter("count >= 1000").orderBy(F.desc("count")).limit(300).select("w").cache())
stop.count()

z3s = ([r.z3 for r in A_all.select(F.explode(F.transform("zips", lambda z: F.substring(z, 1, 3))).alias("z3"))
        .filter(F.col("z3").rlike("^3[2-4]")).distinct().orderBy("z3").collect()] if ARG.upper() == "FL" else ARG.split(","))
print(f"ZIP3 slices: {len(z3s)} -> {z3s}", flush=True)
B_cand = (sb_all.withColumn("z3s", F.array_distinct(F.transform("sb_zips", lambda z: F.substring(z, 1, 3))))
          .filter(F.arrays_overlap("z3s", F.array(*[F.lit(z) for z in z3s]))).cache())
print(f"Sunbiz entities in these slices: {B_cand.count()}", flush=True)

tf = HashingTF(inputCol="sh", outputCol="v", numFeatures=1 << 18, binary=True)
lsh = MinHashLSH(inputCol="v", outputCol="h", numHashTables=TABLES, seed=SEED).fit(tf.transform(A_all.limit(1)))

first = True
for z3 in z3s:
    t = time.time()
    in3 = lambda arr: F.exists(arr, lambda z: z.startswith(z3))
    A = A_all.filter(in3(F.col("zips")))
    Bs = B_cand.filter(F.array_contains("z3s", z3)).withColumn("ssh", shingles("sn")).withColumn("b_id", F.monotonically_increasing_id()).cache()
    exact = A.join(Bs, A.n == Bs.sn).filter(F.arrays_overlap("zips", "sb_zips")).select("npi", "doc_number")
    tw = (A.select("a_id", F.explode("zips").alias("z"), F.explode(F.array_distinct(F.split("n", " "))).alias("w"))
          .filter(F.length("w") >= 3).join(F.broadcast(stop), "w", "left_anti"))
    sw = (Bs.select("b_id", F.explode("sb_zips").alias("z"), F.explode(F.array_distinct(F.split("sn", " "))).alias("w"))
          .filter(F.length("w") >= 3).join(F.broadcast(stop), "w", "left_anti"))
    fuzzy = (tw.join(sw, ["z", "w"]).select("a_id", "b_id").distinct().join(A, "a_id").join(Bs, "b_id")
             .filter(jac(F.col("sh"), F.col("ssh")) >= SIM).select("npi", "doc_number"))
    BLK = exact.unionByName(fuzzy).distinct()
    Av = tf.transform(A).select("a_id", "npi", "zips", "v")
    Bv = tf.transform(Bs.withColumnRenamed("ssh", "sh")).select("b_id", "doc_number", "sb_zips", "v")
    L = (lsh.approxSimilarityJoin(Av, Bv, 1 - SIM + 1e-9, distCol="dist")
         .filter(F.arrays_overlap("datasetA.zips", "datasetB.sb_zips"))
         .select(F.col("datasetA.a_id").alias("a_id"), F.col("datasetB.b_id").alias("b_id"),
                 F.col("datasetA.npi").alias("npi"), F.col("datasetB.doc_number").alias("doc_number")))
    only = (L.join(BLK, ["npi", "doc_number"], "left_anti")
            .join(A.select("a_id", "raw", "n", "sh"), "a_id").join(Bs.select("b_id", "corp_name", "sn", "ssh", "sb_zips"), "b_id")
            .withColumn("sim", jac(F.col("sh"), F.col("ssh")))
            .withColumn("z3", F.lit(z3)).drop("sh", "ssh", "a_id", "b_id"))
    only.write.mode("overwrite" if first else "append").parquet(TMP)
    first = False
    Bs.unpersist()
    print(f"DONE {z3}: {round(time.time() - t, 1)} s", flush=True)

# ---------------- tier the LSH-only pairs like production ----------------
off = spark.read.parquet(f"{S}/sunbiz_officer/")
c_odoc, c_oname, c_otype = pick(off, ["doc_number"]), pick(off, ["name", "officer_name"]), pick(off, ["type", "officer_type"])
if c_otype:
    off = off.filter(F.col(c_otype).isNull() | (F.upper(F.col(c_otype)) != "C"))
OFF = (off.select(F.col(c_odoc).cast("string").alias("doc_number"), F.explode(person_keys(F.col(c_oname))).alias("ao_key"))
       .distinct())
O = spark.read.parquet(TMP)
best = (O.groupBy("npi", "doc_number").agg(F.max("sim").alias("sim"), F.first("raw").alias("nppes_name"),
                                          F.first("corp_name").alias("corp_name"), F.first("z3").alias("z3")))
best = (best.join(org.select("npi", "ao_key"), "npi", "left")
        .join(OFF.withColumn("officer_match", F.lit(1)), ["doc_number", "ao_key"], "left")
        .withColumn("officer_match", F.coalesce("officer_match", F.lit(0)))
        .withColumn("tier", F.when((F.col("officer_match") == 1) & (F.col("sim") >= 0.6), "High")
                             .when(F.col("sim") >= 0.8, "Medium").otherwise("below_tier"))
        .dropDuplicates(["npi", "doc_number"]))
prod = (spark.read.parquet(f"{G}/entity_match/").filter("rank_in_npi = 1")
        .select(F.col("npi").cast("string").alias("npi"), F.col("tier").alias("prod_best_tier")))
best = (best.join(prod, "npi", "left").withColumn("prod_best_tier", F.coalesce("prod_best_tier", F.lit("no link"))).cache())
print(f"=== LSH-ONLY PAIRS: {best.count()} | by tier and production best link ===", flush=True)
best.groupBy("tier", "prod_best_tier").count().orderBy("tier", "prod_best_tier").show(30, truncate=False)
new_hm = best.filter(F.col("tier").isin("High", "Medium"))
print(f"NEW_LINKS High/Medium pairs: {new_hm.count()} | NPIs: {new_hm.select('npi').distinct().count()} | "
      f"NPIs with no production link: {new_hm.filter(F.col('prod_best_tier') == 'no link').select('npi').distinct().count()} | "
      f"NPIs whose production best was only a Lead: {new_hm.filter(F.col('prod_best_tier') == 'Lead').select('npi').distinct().count()}", flush=True)
(best.select("tier", "prod_best_tier", "npi", "nppes_name", "doc_number", "corp_name", F.round("sim", 3).alias("sim"),
             "officer_match", "z3", F.lit("").alias("same_business_Y_N"), F.lit("").alias("notes"))
     .orderBy("tier", F.desc("sim")).coalesce(1)
     .write.mode("overwrite").option("header", True).csv(f"{R}/lsh_only_tiered/"))
print("total_wall", round(time.time() - T0, 1), flush=True)
