# Author: Paul Kim
# ablation.py : how much of the LEIE classifier is billing behaviour, and how much is specialty?
# Three GBTClassifiers with fixed settings (the CV winner: maxDepth 3, maxIter 40), no cross-validation:
#   all       : every feature used in models.py
#   no_spec   : everything except specialty
#   spec_only : specialty alone (the "which specialties get excluded" prior)
# Plus lift of the union of the rule and KMeans top lists. Reads gold/model_features and gold/model_scores.
import os, time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array

B = os.environ.get("GOLD_BASE", "gs://medicare-db68ab09")
G, R = f"{B}/gold", f"{B}/results"
spark = SparkSession.builder.appName("ablation").getOrCreate()
TRAIN, TEST = [2019, 2020, 2021], [2022, 2023]
NEG_FRAC = float(os.environ.get("NEG_FRAC", "0.05"))
SEED, T0, MET = 42, time.time(), []

def metric(model, name, value):
    MET.append((model, "test_2022_2023", name, float(value)))
    print(f"METRIC {model} | {name} = {value}", flush=True)

feat = (spark.read.parquet(f"{G}/model_features/")
        .join(spark.read.parquet(f"{G}/model_scores/").select("npi", "yr", "residual", "kmeans_dist"), ["npi", "yr"]).cache())
BEHAV = ["x_log_priority", "x_log_excess", "y_log_pay", "x_zspb", "x_zyoy", "x_zshare", "x_flag_share",
         "x_share_flag_share", "x_unscored_share", "x_log_benes", "x_log_codes", "residual", "entity_type_idx"]
VARIANTS = {"all": BEHAV + ["spec_idx"], "no_spec": BEHAV, "spec_only": ["spec_idx"]}

tr = feat.filter(F.col("yr").isin(TRAIN))
pos, neg = tr.filter("label = 1"), tr.filter("label = 0").sample(False, NEG_FRAC, SEED)
n_pos, n_neg = pos.count(), neg.count()
train = pos.withColumn("w", F.lit(n_neg / max(n_pos, 1))).unionByName(neg.withColumn("w", F.lit(1.0))).cache()
test = feat.filter(F.col("yr").isin(TEST)).cache()
n_test = test.count()
base = test.agg(F.avg("label")).first()[0]
print(f"train: {n_pos} positives, {n_neg} sampled negatives | test rows {n_test}, base rate {base}", flush=True)
idx = [StringIndexer(inputCol=c, outputCol=c + "_idx", handleInvalid="keep") for c in ("spec", "entity_type")]

def lift_of(df, score):
    w = Window.orderBy(F.desc(score))
    r = df.withColumn("r", F.row_number().over(w))
    out = {}
    for pct in (0.01, 0.05):
        k = int(n_test * pct)
        hits = r.filter(F.col("r") <= k).agg(F.sum("label")).first()[0] or 0
        out[pct] = (hits, (hits / k) / base)
    return out

for name, cols in VARIANTS.items():
    t = time.time()
    gbt = GBTClassifier(featuresCol="x", labelCol="label", weightCol="w", maxDepth=3, maxIter=40,
                        maxBins=256, subsamplingRate=0.8, seed=SEED)
    model = Pipeline(stages=idx + [VectorAssembler(inputCols=cols, outputCol="x"), gbt]).fit(train)
    p = model.transform(test).withColumn("p", vector_to_array("probability")[1]).select("label", "p", "rawPrediction").cache()
    ev = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction")
    metric(name, "pr_auc", ev.setMetricName("areaUnderPR").evaluate(p))
    metric(name, "roc_auc", ev.setMetricName("areaUnderROC").evaluate(p))
    for pct, (hits, lift) in lift_of(p, "p").items():
        metric(name, f"hits_top{int(pct*100)}pct", hits)
        metric(name, f"lift_top{int(pct*100)}pct", lift)
    metric(name, "train_seconds", round(time.time() - t, 1))
    p.unpersist()

# union of the rule and KMeans top lists
w1, w2 = Window.orderBy(F.desc("x_log_priority")), Window.orderBy(F.desc("kmeans_dist"))
u = test.withColumn("rp", F.row_number().over(w1)).withColumn("rk", F.row_number().over(w2))
for pct in (0.01, 0.05):
    k = int(n_test * pct)
    s = u.filter((F.col("rp") <= k) | (F.col("rk") <= k)).agg(F.count("*").alias("n"), F.sum("label").alias("h")).first()
    metric("union_rule_kmeans", f"size_top{int(pct*100)}pct", s.n)
    metric("union_rule_kmeans", f"hits_top{int(pct*100)}pct", s.h)
    metric("union_rule_kmeans", f"lift_top{int(pct*100)}pct", (s.h / s.n) / base)

print("total_wall", round(time.time() - T0, 1), flush=True)
spark.createDataFrame(MET, "model string, split string, metric string, value double").coalesce(1) \
     .write.mode("overwrite").option("header", True).csv(f"{R}/model_metrics_ablation/")
