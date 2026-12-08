# Author: Paul Kim
# models.py : models stage on the frozen v3.1 gold tables.
#   1. Expected-billing model (GBTRegressor): log pay from patients, code mix, setting, prior-year pay,
#      specialty, state, entity type. Train 2019-2021+2022, test 2023-2024. Residual = billing above expectation.
#   2. LEIE classifier (GBTClassifier): label = excluded after the data year. Train 2019-2021, test 2022-2023,
#      2024 scored only (too little follow-up). on_leie and npi_deactivated are NOT features (Nov 2026 snapshots).
#   3. KMeans and GaussianMixture on standardized anomaly features, as a second opinion.
#   4. Lift at the top 1% and 5% against later exclusions; Jaccard stability of the top 1,000 between years.
#   5. Composite score (rank average of rule priority and model residual) and a Florida composite queue,
#      written separately: fl_review_queue is NOT overwritten.
import os, sys, time, json
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler, StandardScaler
from pyspark.ml.regression import GBTRegressor
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.clustering import KMeans, GaussianMixture
from pyspark.ml.evaluation import RegressionEvaluator, BinaryClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.ml.functions import vector_to_array

B = os.environ.get("GOLD_BASE", "gs://medicare-db68ab09")  # override only for local testing
S, G, R = f"{B}/silver", f"{B}/gold", f"{B}/results"
spark = SparkSession.builder.appName("models").getOrCreate()
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
REG_TRAIN, REG_TEST = [2019, 2020, 2021, 2022], [2023, 2024]
CLF_TRAIN, CLF_TEST = [2019, 2020, 2021], [2022, 2023]
REG_FRAC = float(os.environ.get("REG_FRAC", "0.3"))    # share of training rows for the regressor (speed)
NEG_FRAC = float(os.environ.get("NEG_FRAC", "0.05"))   # share of negatives kept for the classifier (speed)
SEED = 42
T, T0, MET = [], time.time(), []

def step(name, fn):
    t0 = time.time()
    out = fn()
    T.append((name, round(time.time() - t0, 1)))
    print(f"DONE {name}: {T[-1][1]} s", flush=True)
    return out

def metric(model, split, name, value):
    MET.append((model, split, name, float(value) if value is not None else None))
    print(f"METRIC {model} | {split} | {name} = {value}", flush=True)

# ---------- 0. features per provider-year ----------
def features():
    ls = spark.read.parquet(f"{G}/line_scores/")
    agg = (ls.groupBy("npi", "yr").agg(
        F.sum("benes").alias("benes_sum"), F.countDistinct("hcpcs").alias("n_codes"),
        F.avg((F.col("pos") == "O").cast("double")).alias("office_share"),
        F.sum(F.coalesce(F.col("prev_pay"), F.lit(0.0))).alias("prev_pay_sum")))
    ps = spark.read.parquet(f"{G}/provider_scores/")
    leie = (spark.read.parquet(f"{S}/leie/").filter(F.col("NPI").isNotNull())
            .select(F.col("NPI").cast("string").alias("npi"),
                    F.regexp_replace(F.col("EXCLDATE").cast("string"), r"[^0-9]", "").cast("long").alias("excl"))
            .groupBy("npi").agg(F.min("excl").alias("excl_date")))
    f = (ps.join(agg, ["npi", "yr"], "left").join(leie, "npi", "left")
         .withColumn("yr_end", F.col("yr").cast("long") * 10000 + 1231)
         # excluded on or before the end of the data year: should not be billing, label is ambiguous, drop
         .filter(F.col("excl_date").isNull() | (F.col("excl_date") > F.col("yr_end")))
         .withColumn("label", F.col("excl_date").isNotNull().cast("double"))
         .withColumn("y_log_pay", F.log1p("pay_std"))
         .withColumn("x_log_benes", F.log1p(F.coalesce("benes_sum", F.lit(0))))
         .withColumn("x_log_codes", F.log1p(F.coalesce("n_codes", F.lit(0))))
         .withColumn("x_log_lines", F.log1p("lines"))
         .withColumn("x_office", F.coalesce("office_share", F.lit(0.0)))
         .withColumn("x_log_prev", F.log1p(F.coalesce("prev_pay_sum", F.lit(0.0))))
         .withColumn("x_has_prior", (F.coalesce("prev_pay_sum", F.lit(0.0)) > 0).cast("double"))
         .withColumn("x_log_priority", F.log1p("priority"))
         .withColumn("x_log_excess", F.log1p("excess_pay"))
         .withColumn("x_zspb", F.coalesce("max_z_spb", F.lit(0.0)))
         .withColumn("x_zyoy", F.coalesce("max_z_yoy", F.lit(0.0)))
         .withColumn("x_zshare", F.coalesce("max_z_share", F.lit(0.0)))
         .withColumn("x_flag_share", F.col("flagged_lines") / F.col("lines"))
         .withColumn("x_share_flag_share", F.col("share_flag_lines") / F.col("lines"))
         .withColumn("x_unscored_share", F.coalesce(F.col("unscored_pay") / F.col("pay_std"), F.lit(0.0)))
         .withColumn("entity_type", F.coalesce(F.col("entity_type").cast("string"), F.lit("unknown")))
         .withColumn("spec", F.coalesce("spec", F.lit("unknown")))
         .withColumn("state", F.coalesce("state", F.lit("unknown"))))
    f.write.mode("overwrite").partitionBy("yr").parquet(f"{G}/model_features/")

step("features", features)
FEAT = spark.read.parquet(f"{G}/model_features/").cache()
print("provider-years:", FEAT.count(), "| later-excluded positives by year:", flush=True)
FEAT.groupBy("yr").agg(F.count("*").alias("providers"), F.sum("label").alias("later_excluded")).orderBy("yr").show()

idx = [StringIndexer(inputCol=c, outputCol=c + "_idx", handleInvalid="keep") for c in ("spec", "state", "entity_type")]

# ---------- 1. expected-billing model ----------
REG_X = ["x_log_benes", "x_log_codes", "x_log_lines", "x_office", "x_log_prev", "x_has_prior", "spec_idx", "state_idx", "entity_type_idx"]
def regressor():
    train = FEAT.filter(F.col("yr").isin(REG_TRAIN)).sample(False, REG_FRAC, SEED)
    test = FEAT.filter(F.col("yr").isin(REG_TEST))
    gbt = GBTRegressor(featuresCol="xr", labelCol="y_log_pay", maxDepth=6, maxIter=60, maxBins=256,
                       subsamplingRate=0.5, seed=SEED)
    model = Pipeline(stages=idx + [VectorAssembler(inputCols=REG_X, outputCol="xr"), gbt]).fit(train)
    pred = model.transform(test)
    for m in ("rmse", "mae", "r2"):
        metric("gbt_regressor", "test_2023_2024", m,
               RegressionEvaluator(labelCol="y_log_pay", predictionCol="prediction", metricName=m).evaluate(pred))
    # baseline: specialty median log pay from training years
    base = (FEAT.filter(F.col("yr").isin(REG_TRAIN)).groupBy("spec")
            .agg(F.percentile_approx("y_log_pay", 0.5, 1000).alias("prediction")))
    bp = test.join(base, "spec", "left").fillna({"prediction": 0.0})
    for m in ("rmse", "mae", "r2"):
        metric("baseline_specialty_median", "test_2023_2024", m,
               RegressionEvaluator(labelCol="y_log_pay", predictionCol="prediction", metricName=m).evaluate(bp))
    imp = model.stages[-1].featureImportances.toArray().tolist()
    print("regressor feature importance:", sorted(zip(REG_X, [round(v, 3) for v in imp]), key=lambda t: -t[1]), flush=True)
    return (model.transform(FEAT).withColumn("residual", F.col("y_log_pay") - F.col("prediction"))
            .select("npi", "yr", F.col("prediction").alias("pred_log_pay"), "residual"))

RES = step("gbt_regressor", regressor).cache()
FEAT2 = FEAT.join(RES, ["npi", "yr"]).cache()

# ---------- 2. LEIE classifier ----------
CLF_X = ["x_log_priority", "x_log_excess", "y_log_pay", "x_zspb", "x_zyoy", "x_zshare", "x_flag_share",
         "x_share_flag_share", "x_unscored_share", "x_log_benes", "x_log_codes", "residual", "spec_idx", "entity_type_idx"]
def classifier():
    tr = FEAT2.filter(F.col("yr").isin(CLF_TRAIN))
    pos = tr.filter("label = 1")
    neg = tr.filter("label = 0").sample(False, NEG_FRAC, SEED)
    n_pos, n_neg = pos.count(), neg.count()
    print(f"classifier training: {n_pos} positives, {n_neg} sampled negatives", flush=True)
    train = pos.withColumn("w", F.lit(n_neg / max(n_pos, 1))).unionByName(neg.withColumn("w", F.lit(1.0)))
    gbt = GBTClassifier(featuresCol="xc", labelCol="label", weightCol="w", maxBins=256, seed=SEED, subsamplingRate=0.8)
    pipe = Pipeline(stages=idx + [VectorAssembler(inputCols=CLF_X, outputCol="xc"), gbt])
    grid = ParamGridBuilder().addGrid(gbt.maxDepth, [3, 5]).addGrid(gbt.maxIter, [40]).build()
    ev = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
    cv = CrossValidator(estimator=pipe, estimatorParamMaps=grid, evaluator=ev, numFolds=3, seed=SEED, parallelism=2)
    model = cv.fit(train).bestModel
    best = model.stages[-1]
    print(f"best classifier: maxDepth={best.getMaxDepth()} maxIter={best.getMaxIter()}", flush=True)
    scored = (model.transform(FEAT2).withColumn("leie_prob", vector_to_array("probability")[1])
              .select("npi", "yr", "leie_prob", "rawPrediction", "label"))
    te = scored.filter(F.col("yr").isin(CLF_TEST))
    metric("gbt_classifier", "test_2022_2023", "pr_auc", ev.evaluate(te))
    metric("gbt_classifier", "test_2022_2023", "roc_auc", ev.setMetricName("areaUnderROC").evaluate(te))
    base_rate = te.agg(F.avg("label")).first()[0]
    metric("gbt_classifier", "test_2022_2023", "base_rate", base_rate)
    # precision, recall and F1 at the top 1% of predicted probability
    n = te.count()
    k = max(int(n * 0.01), 1)
    w = Window.orderBy(F.desc("leie_prob"))
    top = te.withColumn("r", F.row_number().over(w)).filter(F.col("r") <= k)
    tp = top.agg(F.sum("label")).first()[0] or 0
    P = te.agg(F.sum("label")).first()[0] or 0
    prec, rec = tp / k, (tp / P if P else 0.0)
    metric("gbt_classifier", "test_2022_2023", "precision_top1pct", prec)
    metric("gbt_classifier", "test_2022_2023", "recall_top1pct", rec)
    metric("gbt_classifier", "test_2022_2023", "f1_top1pct", (2 * prec * rec / (prec + rec)) if prec + rec else 0.0)
    imp = best.featureImportances.toArray().tolist()
    print("classifier feature importance:", sorted(zip(CLF_X, [round(v, 3) for v in imp]), key=lambda t: -t[1]), flush=True)
    return scored.select("npi", "yr", "leie_prob")

PROB = step("gbt_classifier", classifier).cache()

# ---------- 3. clustering second opinion ----------
CL_X = ["x_zspb", "x_zyoy", "x_zshare", "x_flag_share", "residual"]
def clustering():
    base = FEAT2.select("npi", "yr", *CL_X)
    asm = VectorAssembler(inputCols=CL_X, outputCol="raw")
    sc = StandardScaler(inputCol="raw", outputCol="xk", withMean=True, withStd=True)
    prep = Pipeline(stages=[asm, sc]).fit(base)
    x = prep.transform(base)
    sample = x.sample(False, 0.1, SEED).cache()
    km = KMeans(featuresCol="xk", k=8, seed=SEED).fit(sample)
    centers = [c.tolist() for c in km.clusterCenters()]
    bc = spark.sparkContext.broadcast(centers)
    @F.udf("double")
    def dist(v, c):
        cc = bc.value[c]
        return float(sum((a - b) ** 2 for a, b in zip(v.toArray().tolist(), cc)) ** 0.5)
    x = km.transform(x).withColumnRenamed("prediction", "k_cluster").withColumn("kmeans_dist", dist("xk", "k_cluster"))
    gmm = GaussianMixture(featuresCol="xk", k=8, seed=SEED, maxIter=50).fit(sample.limit(200000))
    x = (gmm.transform(x).withColumn("gmm_maxprob", F.array_max(vector_to_array("probability")))
           .select("npi", "yr", "k_cluster", "kmeans_dist", "gmm_maxprob"))
    print("kmeans cluster sizes (sample):", sorted(km.summary.clusterSizes), flush=True)
    return x

CLU = step("clustering", clustering).cache()

# ---------- 4. scores, composite, lift, stability ----------
def assemble():
    s = (FEAT2.select("npi", "yr", "spec", "state", "entity_type", "priority", "excess_pay", "pay_std", "label", "residual", "pred_log_pay")
         .join(PROB, ["npi", "yr"], "left").join(CLU, ["npi", "yr"], "left"))
    wy = Window.partitionBy("yr")
    s = (s.withColumn("pct_priority", F.percent_rank().over(wy.orderBy("priority")))
          .withColumn("pct_residual", F.percent_rank().over(wy.orderBy("residual")))
          .withColumn("composite", (F.col("pct_priority") + F.col("pct_residual")) / 2))
    s.write.mode("overwrite").partitionBy("yr").parquet(f"{G}/model_scores/")

step("assemble_scores", assemble)
SC = spark.read.parquet(f"{G}/model_scores/").cache()

def lift():
    te = SC.filter(F.col("yr").isin(CLF_TEST))
    base_rate = te.agg(F.avg("label")).first()[0] or 0.0
    n = te.count()
    for score in ("priority", "residual", "leie_prob", "kmeans_dist", "composite"):
        w = Window.orderBy(F.desc(score))
        r = te.withColumn("r", F.row_number().over(w))
        for pct in (0.01, 0.05):
            k = max(int(n * pct), 1)
            hits = r.filter(F.col("r") <= k).agg(F.sum("label")).first()[0] or 0
            metric(score, "test_2022_2023", f"lift_top{int(pct*100)}pct", (hits / k) / base_rate if base_rate else None)
            metric(score, "test_2022_2023", f"hits_top{int(pct*100)}pct", hits)
    # rank stability: Jaccard of the national top 1,000 by priority, consecutive years
    yrs = sorted(row.yr for row in SC.select("yr").distinct().collect())
    top = {}
    for y in yrs:
        top[y] = {row.npi for row in SC.filter(F.col("yr") == y).orderBy(F.desc("priority")).limit(1000).select("npi").collect()}
    for a, b in zip(yrs, yrs[1:]):
        metric("priority", f"{a}_vs_{b}", "jaccard_top1000", len(top[a] & top[b]) / len(top[a] | top[b]))

step("lift_and_stability", lift)

# ---------- 5. Florida composite queue (separate table) ----------
def fl_composite():
    w = Window.partitionBy("yr").orderBy(F.desc("composite"))
    q = (SC.filter((F.col("state") == "FL") & (F.col("priority") > 0))
           .withColumn("composite_rank", F.row_number().over(w)).filter(F.col("composite_rank") <= 500))
    q.coalesce(1).write.mode("overwrite").parquet(f"{G}/fl_review_queue_composite/")
    main = spark.read.parquet(f"{G}/fl_review_queue/").filter("yr = 2024").select("npi")
    comp = q.filter("yr = 2024").select("npi")
    print(f"FL 2024: composite queue overlaps the rule queue on {comp.join(main, 'npi').count()} of 500", flush=True)

step("fl_composite_queue", fl_composite)

T.append(("total_wall", round(time.time() - T0, 1)))
print("=== STAGE TIMES (seconds) ===", T, flush=True)
spark.createDataFrame(MET, "model string, split string, metric string, value double").coalesce(1) \
     .write.mode("overwrite").option("header", True).csv(f"{R}/model_metrics/")
spark.createDataFrame(T, "stage string, seconds double").withColumn("config", F.lit("models_v1")) \
     .coalesce(1).write.mode("append").option("header", True).csv(f"{R}/stage_times/")
