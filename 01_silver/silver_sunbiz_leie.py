# Author: Halima Younus
import re, time
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("silver_sunbiz_leie").getOrCreate()
B, S = "gs://medicare-db68ab09/bronze", "gs://medicare-db68ab09/silver"
rd = lambda p: spark.read.option("header", True).csv(p)
# stages finished in the previous run (job 9309e94e)
T = [("silver_partb_prov", 290.4), ("silver_nppes", 107.1), ("silver_ppef", 22.7)]

def clean(df):
    return df.toDF(*[re.sub(r"[^0-9A-Za-z]+", "_", c).strip("_") for c in df.columns])

def step(name, fn):
    t0 = time.time()
    fn()
    T.append((name, round(time.time() - t0, 1)))
    print(f"DONE {name}: {T[-1][1]} s", flush=True)

def sunbiz():
    # one pass over the text, no cache: write entities with the officer array,
    # then build the officer table from that compact Parquet
    line = spark.read.text(f"{B}/sunbiz/2026-Q4/")
    def s(start, length):
        return F.trim(F.substring("value", start, length))
    blocks = [F.struct(
        s(669 + i * 128, 4).alias("title"), s(673 + i * 128, 1).alias("type"),
        s(674 + i * 128, 42).alias("name"), s(716 + i * 128, 42).alias("addr"),
        s(758 + i * 128, 28).alias("city"), s(786 + i * 128, 2).alias("state"),
        s(788 + i * 128, 5).alias("zip5")) for i in range(6)]
    ent = line.select(
        s(1, 12).alias("doc_number"), s(13, 192).alias("corp_name"),
        s(205, 1).alias("status"), s(206, 15).alias("filing_type"),
        s(221, 42).alias("prin_addr1"), s(305, 28).alias("prin_city"),
        s(333, 2).alias("prin_state"), s(335, 5).alias("prin_zip5"),
        s(473, 8).alias("file_date"), s(495, 1).alias("more_than_6_officers"),
        s(545, 42).alias("ra_name"), s(588, 42).alias("ra_addr"), s(660, 5).alias("ra_zip5"),
        F.array(*blocks).alias("officers"))
    ent.write.mode("overwrite").parquet(f"{S}/sunbiz_entity/")
    e = spark.read.parquet(f"{S}/sunbiz_entity/")
    (e.select("doc_number", F.explode("officers").alias("o")).select("doc_number", "o.*")
       .filter(F.col("name") != "").write.mode("overwrite").parquet(f"{S}/sunbiz_officer/"))

def leie():
    le = rd(f"{B}/leie/2026-11/updated.csv")
    le = (le.withColumn("NPI", F.when(F.col("NPI") != "0000000000", F.col("NPI")))
            .withColumn("excl_date", F.to_date("EXCLDATE", "yyyyMMdd")))
    clean(le).write.mode("overwrite").parquet(f"{S}/leie/")

step("silver_sunbiz", sunbiz)
step("silver_leie", leie)

print("\n=== ROW COUNTS ===", flush=True)
for t in ["partb_prov", "nppes", "nppes_othername", "nppes_pl", "nppes_deactivated", "ppef_enrollment",
          "ppef_reassignment", "sunbiz_entity", "sunbiz_officer", "leie"]:
    print(t, spark.read.parquet(f"{S}/{t}/").count(), flush=True)
print("=== OFFICER TITLES ===", flush=True)
spark.read.parquet(f"{S}/sunbiz_officer/").groupBy("title").count().orderBy(F.desc("count")).show(12)
print("=== ENTITY STATUS ===", flush=True)
spark.read.parquet(f"{S}/sunbiz_entity/").groupBy("status").count().show()
print("=== DEACTIVATED COLUMNS ===", spark.read.parquet(f"{S}/nppes_deactivated/").columns, flush=True)
print("=== STAGE TIMES (seconds) ===", T, flush=True)
(spark.createDataFrame(T, "stage string, seconds double").withColumn("config", F.lit("dev_4vcpu_capped"))
     .coalesce(1).write.mode("append").option("header", True).csv("gs://medicare-db68ab09/results/stage_times/"))
