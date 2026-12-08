# Author: Lyne Chirimumimba (measures, peer baselines, z-scores); Paul Kim (scoring v3.1, benchmark timing)
# gold_scores_scaling.py : benchmark copy of gold_scores_v3.py (v3.1 logic unchanged). Original header:
# gold_scores_v3.py : six-year scoring with the four fixes found in A2.
#   1. Missing z stays missing when capping (v2 turned it into -10 on screen).
#   2. z is computed on log(services per patient), log(1 + growth) and log(code share): the raw ratios are right-skewed.
#   3. Peer fallback: specialty x code x place x year; if that group is too small or has no spread,
#      code x place x year across all specialties. peer_level_<measure> records which one was used.
#   4. Zero spread: if MAD = 0, use 1.2533 x mean absolute deviation; if that is 0 too, the line is not scored
#      (codes billed once per patient).
#   v3.1 (Nov 18): growth gets a third peer level, code family (first 3 characters of HCPCS) x place x year,
#   because rare genetic codes have under 30 growth peers even across all specialties; and an intensity flag
#   also needs services per patient at least 1.25 x the peer median, because the mean-deviation fallback
#   flagged lines only 8% above a peer median of exactly 1.
#   Also: prev_pay is kept only when the prior year is the year just before. In v2, a line billed in 2022 and 2024
#   but not 2023 carried 2022's pay as prev_pay with no growth value (the 181,921 unexplained 2024 lines).
# Usage: gcloud dataproc jobs submit pyspark gs://.../gold_scores_v3.py ... -- 2019,2020,2021,2022,2023,2024 work_12vcpu_v3
import os, sys, time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

B = os.environ.get("GOLD_BASE", "gs://medicare-db68ab09")  # override only for local testing
# Scaling copy (Nov 30): the 3rd argument sends every gold write to a scratch folder, so benchmark runs on
# 1, 2 or 4 years can never overwrite the production gold tables (fl_review_queue is a full overwrite).
OUT = sys.argv[3] if len(sys.argv) > 3 else None
if OUT is None or "/gold_scaling/" not in OUT:
    raise SystemExit("gold_scores_scaling.py needs a 3rd argument under gs://.../gold_scaling/ (refusing to touch production gold)")
S, G, R = f"{B}/silver", OUT.rstrip("/"), f"{B}/results"
spark = SparkSession.builder.appName("gold_scores_v3_1").getOrCreate()
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
YEARS = [int(y) for y in (sys.argv[1] if len(sys.argv) > 1 else "2019,2020,2021,2022,2023,2024").split(",")]
CONFIG = sys.argv[2] if len(sys.argv) > 2 else "work_12vcpu_v3_1"
MIN_N, ACC = 30, 200          # minimum peer-group size; percentile accuracy (default 10000 ran out of memory)
ZCAP, ZFLAG = 10.0, 3.0
L1 = ["spec", "hcpcs", "pos", "yr"]
L2 = ["hcpcs", "pos", "yr"]
L3 = ["fam", "pos", "yr"]     # growth only
SPB_FLOOR = 1.25            # intensity flag also needs spb >= 1.25 x peer median [design choice]
MEAS = ["spb", "yoy", "code_share"]
INV = {"spb": F.exp, "yoy": F.expm1, "code_share": F.exp}   # back to the raw scale for medians
T, T0 = [], time.time()

def step(name, fn):
    t0 = time.time()
    out = fn()
    T.append((name, round(time.time() - t0, 1)))
    print(f"DONE {name}: {T[-1][1]} s", flush=True)
    return out

def exists(p):
    try:
        spark.read.parquet(p).limit(1).count()
        return True
    except Exception:
        return False

def rm(p):
    jp = spark._jvm.org.apache.hadoop.fs.Path(p)
    jp.getFileSystem(spark._jsc.hadoopConfiguration()).delete(jp, True)

# keep the v2 queue once, for the v2 vs v3 comparison
if exists(f"{G}/fl_review_queue/") and not exists(f"{G}/fl_review_queue_v2/"):
    spark.read.parquet(f"{G}/fl_review_queue/").write.parquet(f"{G}/fl_review_queue_v2/")
old = (spark.read.parquet(f"{G}/fl_review_queue_v2/").filter("yr = 2024").select("npi", "spec", "rank").collect()
       if exists(f"{G}/fl_review_queue_v2/") else [])

# ---------- 1. measures (all years at once, because growth needs the prior year) ----------
def measures():
    pb = spark.read.parquet(f"{S}/partb_prov_svc/").filter(F.col("data_year").isin(YEARS))
    pb.createOrReplaceTempView("pb")
    m = spark.sql("""
    WITH b AS (
      SELECT Rndrng_NPI AS npi, Rndrng_Prvdr_Type AS spec, HCPCS_Cd AS hcpcs, HCPCS_Desc AS hcpcs_desc,
             Place_Of_Srvc AS pos, data_year AS yr, state,
             Tot_Benes AS benes, Tot_Srvcs AS srvcs, pay_std
      FROM pb)
    SELECT b.*,
      srvcs / benes AS spb,
      pay_std / SUM(pay_std) OVER (PARTITION BY hcpcs, state, yr) AS code_share,
      LAG(yr)      OVER (PARTITION BY npi, hcpcs, pos ORDER BY yr) AS prev_yr,
      LAG(pay_std) OVER (PARTITION BY npi, hcpcs, pos ORDER BY yr) AS prev_pay
    FROM b""")
    contiguous = F.col("prev_yr") == F.col("yr") - 1
    m = (m.withColumn("gap_prior", F.col("prev_yr").isNotNull() & ~contiguous)
          .withColumn("prev_pay", F.when(contiguous, F.col("prev_pay")))
          .withColumn("yoy", F.when(contiguous & (F.col("prev_pay") >= 1000) & (F.col("prev_yr") != 2020),
                                    (F.col("pay_std") - F.col("prev_pay")) / F.col("prev_pay")))
          .withColumn("t_spb", F.when(F.col("spb") > 0, F.log("spb")))
          .withColumn("t_yoy", F.when(F.col("yoy") > -1, F.log1p("yoy")))
          .withColumn("t_code_share", F.when(F.col("code_share") > 0, F.log("code_share")))
          .withColumn("fam", F.substring("hcpcs", 1, 3)))
    m.write.mode("overwrite").partitionBy("yr").parquet(f"{G}/_tmp_measures/")

step("gold_measures", measures)

# ---------- 2. robust z with peer fallback, one year at a time (bounds memory) ----------
def level_stats(d, keys, tag):
    med = d.groupBy(keys).agg(*[F.percentile_approx("t_" + c, 0.5, ACC).alias(f"{c}_med{tag}") for c in MEAS],
                              *[F.count("t_" + c).alias(f"{c}_n{tag}") for c in MEAS])
    x = d.select(*keys, *["t_" + c for c in MEAS]).join(med, keys)
    x = x.select(*keys, *[F.abs(F.col("t_" + c) - F.col(f"{c}_med{tag}")).alias(f"{c}_dev") for c in MEAS])
    spread = x.groupBy(keys).agg(*[F.percentile_approx(f"{c}_dev", 0.5, ACC).alias(f"{c}_mad{tag}") for c in MEAS],
                                 *[F.avg(f"{c}_dev").alias(f"{c}_meanad{tag}") for c in MEAS])
    return med.join(spread, keys)

def scale(c, tag):
    return (F.when(F.col(f"{c}_mad{tag}") > 0, 1.4826 * F.col(f"{c}_mad{tag}"))
             .when(F.col(f"{c}_meanad{tag}") > 0, 1.253314 * F.col(f"{c}_meanad{tag}")))

def score_year(y):
    d = spark.read.parquet(f"{G}/_tmp_measures/").filter(F.col("yr") == y)
    z = (d.join(level_stats(d, L1, "1"), L1, "left").join(level_stats(d, L2, "2"), L2, "left")
          .join(level_stats(d, L3, "3"), L3, "left"))
    for c in MEAS:
        ok1 = (F.col(f"{c}_n1") >= MIN_N) & scale(c, "1").isNotNull()
        ok2 = (F.col(f"{c}_n2") >= MIN_N) & scale(c, "2").isNotNull()
        ok3 = ((F.col(f"{c}_n3") >= MIN_N) & scale(c, "3").isNotNull()) if c == "yoy" else F.lit(False)
        lvl = F.when(F.col("t_" + c).isNull(), F.lit(None)).when(ok1, F.lit(1)).when(ok2, F.lit(2)).when(ok3, F.lit(3))
        z = z.withColumn("peer_level_" + c, lvl.cast("int"))
        pick = lambda a, b, e: (F.when(F.col("peer_level_" + c) == 1, a).when(F.col("peer_level_" + c) == 2, b)
                                 .when(F.col("peer_level_" + c) == 3, e))
        med_t = pick(F.col(f"{c}_med1"), F.col(f"{c}_med2"), F.col(f"{c}_med3"))
        z = (z.withColumn("z_" + c, (F.col("t_" + c) - med_t) / pick(scale(c, "1"), scale(c, "2"), scale(c, "3")))
              .withColumn(c + "_med", INV[c](F.coalesce(med_t, F.col(f"{c}_med1"))))
              .withColumn(c + "_n", F.coalesce(pick(F.col(f"{c}_n1"), F.col(f"{c}_n2"), F.col(f"{c}_n3")), F.col(f"{c}_n1")))
              .withColumn("zc_" + c, F.when(F.col("z_" + c).isNull(), F.lit(None).cast("double"))
                                      .otherwise(F.least(F.greatest(F.col("z_" + c), F.lit(-ZCAP)), F.lit(ZCAP)))))
    z = z.drop(*[f"{c}_{s}{t}" for c in MEAS for s in ("med", "n", "mad", "meanad") for t in ("1", "2", "3")],
               *["t_" + c for c in MEAS], "fam")
    hit = lambda c: F.coalesce(F.col("zc_" + c) >= ZFLAG, F.lit(False))
    z = (z.withColumn("flag_spb", hit("spb") & F.coalesce(F.col("spb") >= SPB_FLOOR * F.col("spb_med"), F.lit(False)))
          .withColumn("flag_yoy", hit("yoy"))
          .withColumn("expected_pay", F.col("spb_med") * F.col("benes") * (F.col("pay_std") / F.col("srvcs")))
          .withColumn("excess_intensity", F.when(F.col("flag_spb"), F.greatest(F.col("pay_std") - F.col("expected_pay"), F.lit(0.0))).otherwise(0.0))
          .withColumn("excess_growth", F.when(F.col("flag_yoy"), F.greatest(F.col("pay_std") - F.col("prev_pay") * (1 + F.col("yoy_med")), F.lit(0.0))).otherwise(0.0))
          .withColumn("excess_pay", F.greatest("excess_intensity", "excess_growth"))
          .withColumn("flags", F.col("flag_spb").cast("int") + F.col("flag_yoy").cast("int"))
          .withColumn("share_flag", hit("code_share"))
          .withColumn("priority", F.col("excess_pay") * F.col("flags")))
    z.write.mode("overwrite").partitionBy("yr").parquet(f"{G}/line_scores/")

def scores():
    for y in YEARS:
        t0 = time.time()
        score_year(y)
        print(f"  scored {y}: {round(time.time() - t0, 1)} s", flush=True)

step("gold_line_scores", scores)
rm(f"{G}/_tmp_measures/")

# ---------- 3. provider scores + Florida queue (every year) ----------
def providers():
    z = spark.read.parquet(f"{G}/line_scores/").filter(F.col("yr").isin(YEARS))
    prov = (z.groupBy("npi", "spec", "state", "yr")
              .agg(F.sum("priority").alias("priority"), F.sum("excess_pay").alias("excess_pay"),
                   F.sum("pay_std").alias("pay_std"), F.count("*").alias("lines"),
                   F.max("z_spb").alias("max_z_spb"), F.max("z_yoy").alias("max_z_yoy"),
                   F.max("z_code_share").alias("max_z_share"),
                   F.max_by("hcpcs", "priority").alias("top_hcpcs"),
                   F.max_by("hcpcs_desc", "priority").alias("top_hcpcs_desc"),
                   F.sum(F.when(F.col("flags") > 0, 1).otherwise(0)).alias("flagged_lines"),
                   F.sum(F.col("share_flag").cast("int")).alias("share_flag_lines"),
                   F.sum(F.when(F.col("z_spb").isNull() & F.col("z_yoy").isNull(), F.col("pay_std")).otherwise(0.0)).alias("unscored_pay")))
    np_ = spark.read.parquet(f"{S}/nppes/").select(
        "npi", "entity_type", "prac_city", "prac_zip5",
        F.coalesce(F.col("org_name"), F.concat_ws(" ", "first_name", "last_name")).alias("provider_name"))
    le = spark.read.parquet(f"{S}/leie/").filter(F.col("NPI").isNotNull()).select(F.col("NPI").alias("npi")).distinct().withColumn("on_leie", F.lit(True))
    de = spark.read.parquet(f"{S}/nppes_deactivated/").select("npi").distinct().withColumn("npi_deactivated", F.lit(True))
    prov = (prov.join(np_, "npi", "left").join(le, "npi", "left").join(de, "npi", "left")
                .fillna({"on_leie": False, "npi_deactivated": False}))
    prov.write.mode("overwrite").partitionBy("yr").parquet(f"{G}/provider_scores/")
    p = spark.read.parquet(f"{G}/provider_scores/")
    w = Window.partitionBy("yr").orderBy(F.desc("priority"))
    q = (p.filter((F.col("state") == "FL") & (F.col("priority") > 0))
          .withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= 500))
    q.coalesce(1).write.mode("overwrite").parquet(f"{G}/fl_review_queue/")

step("gold_providers_queue", providers)

# ---------- 4. strategic roll-ups + national code trend ----------
def strategic():
    z = spark.read.parquet(f"{G}/line_scores/")
    (z.groupBy("yr", "state", "spec").agg(F.sum("pay_std").alias("pay_std"), F.sum("excess_pay").alias("excess_pay"),
                                          F.countDistinct("npi").alias("providers"))
      .coalesce(4).write.mode("overwrite").parquet(f"{G}/rollup_state_spec/"))
    (z.groupBy("yr", "state", "hcpcs", "hcpcs_desc").agg(F.sum("pay_std").alias("pay_std"), F.sum("excess_pay").alias("excess_pay"),
                                                         F.countDistinct("npi").alias("providers"))
      .coalesce(8).write.mode("overwrite").parquet(f"{G}/rollup_state_code/"))
    allpb = spark.read.parquet(f"{S}/partb_prov_svc/")
    (allpb.groupBy(F.col("HCPCS_Cd").alias("hcpcs"), F.col("data_year").alias("yr"))
          .agg(F.first("HCPCS_Desc").alias("hcpcs_desc"), F.sum("pay_std").alias("pay_std"),
               F.sum("Tot_Srvcs").alias("srvcs"), F.countDistinct("Rndrng_NPI").alias("providers"))
          .coalesce(1).write.mode("overwrite").parquet(f"{G}/national_code_trend/"))

step("gold_strategic", strategic)

# ---------- 5. checks ----------
z = spark.read.parquet(f"{G}/line_scores/")
print("=== v3 MEASURE COVERAGE AND FLAG RATES BY YEAR ===", flush=True)
(z.groupBy("yr").agg(
    F.count("*").alias("lines"),
    F.sum(F.col("gap_prior").cast("int")).alias("gap_prior"),
    F.count("z_spb").alias("scored_spb"), F.count("z_yoy").alias("scored_yoy"), F.count("z_code_share").alias("scored_share"),
    F.sum(F.col("peer_level_spb").isin(2).cast("int")).alias("spb_fallback"),
    F.sum(F.col("peer_level_yoy").isin(2).cast("int")).alias("yoy_fallback"),
    F.sum(F.col("peer_level_yoy").isin(3).cast("int")).alias("yoy_family"),
    F.round(100 * F.avg(F.col("flag_spb").cast("int")), 2).alias("pct_spb_flag"),
    F.sum((F.col("yoy").isNotNull() & F.col("z_yoy").isNull()).cast("int")).alias("yoy_no_z"),
    F.round(100 * F.avg((F.col("z_spb") >= 3).cast("int")), 2).alias("pct_spb_ge3"),
    F.round(100 * F.avg((F.col("z_yoy") >= 3).cast("int")), 2).alias("pct_yoy_ge3"),
    F.round(F.sum((F.col("z_spb") >= 3).cast("int")) / F.sum((F.col("z_spb") <= -3).cast("int")), 1).alias("spb_tail_ratio"),
    F.round(F.sum((F.col("z_yoy") >= 3).cast("int")) / F.sum((F.col("z_yoy") <= -3).cast("int")), 1).alias("yoy_tail_ratio"),
    F.round(F.sum("pay_std") / 1e9, 2).alias("paid_busd"), F.round(F.sum("excess_pay") / 1e9, 2).alias("excess_busd"))
  .orderBy("yr").show(10, False))

q = spark.read.parquet(f"{G}/fl_review_queue/")
print("=== FLORIDA QUEUE v3 BY YEAR ===", flush=True)
(q.groupBy("yr").agg(F.count("*").alias("providers"), F.round(F.sum("excess_pay") / 1e6, 1).alias("excess_musd"),
                     F.round(F.min("excess_pay")).alias("min_excess"),
                     F.sum(F.col("npi_deactivated").cast("int")).alias("deactivated"),
                     F.sum(F.col("on_leie").cast("int")).alias("on_leie")).orderBy("yr").show(10, False))
print("=== FLORIDA QUEUE v3 2024, TOP 10 (no names) ===", flush=True)
(q.filter("yr = 2024").orderBy("rank").select("rank", "spec", "top_hcpcs", F.substring("top_hcpcs_desc", 1, 35).alias("top_code_desc"),
    F.round(F.col("priority") / 1e3, 0).alias("priority_k"), F.round(F.col("excess_pay") / 1e3, 0).alias("excess_k_usd"),
    "flagged_lines", "lines").show(10, False))
new = q.filter("yr = 2024").select("npi", "spec", "rank").collect()
if old:
    o, n = {r.npi for r in old}, {r.npi for r in new}
    o100, n100 = {r.npi for r in old if r.rank <= 100}, {r.npi for r in new if r.rank <= 100}
    print(f"=== v2 vs v3 (2024): overlap top 500 = {len(o & n)} of {len(n)} | overlap top 100 = {len(o100 & n100)} of {len(n100)} ===", flush=True)
    from collections import Counter
    print("v2 top 100 specialties:", Counter(r.spec for r in old if r.rank <= 100).most_common(6), flush=True)
    print("v3 top 100 specialties:", Counter(r.spec for r in new if r.rank <= 100).most_common(6), flush=True)

T.append(("total_wall", round(time.time() - T0, 1)))
print("=== STAGE TIMES (seconds) ===", T, flush=True)
(spark.createDataFrame(T, "stage string, seconds double").withColumn("config", F.lit(CONFIG))
     .withColumn("years", F.lit(",".join(map(str, YEARS))))
     .coalesce(1).write.mode("append").option("header", True).csv(f"{R}/stage_times/"))
