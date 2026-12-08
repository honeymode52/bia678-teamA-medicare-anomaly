# Author: Halima Younus
import re, time
from functools import reduce
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("silver_rest").getOrCreate()
B, S = "gs://medicare-db68ab09/bronze", "gs://medicare-db68ab09/silver"
rd = lambda p: spark.read.option("header", True).csv(p)
T = []

def clean(df):
    # Parquet rejects spaces and brackets in column names
    return df.toDF(*[re.sub(r"[^0-9A-Za-z]+", "_", c).strip("_") for c in df.columns])

def step(name, fn):
    t0 = time.time()
    fn()
    T.append((name, round(time.time() - t0, 1)))
    print(f"DONE {name}: {T[-1][1]} s", flush=True)

def partb_prov():
    parts = [rd(f"{B}/cms_partb_prov/year={y}/").withColumn("data_year", F.lit(y)) for y in range(2019, 2025)]
    df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), parts)
    for c in ["Tot_Benes", "Tot_Srvcs", "Tot_Sbmtd_Chrg", "Tot_Mdcr_Alowd_Amt", "Tot_Mdcr_Pymt_Amt", "Tot_Mdcr_Stdzd_Amt"]:
        if c in df.columns:
            df = df.withColumn(c, F.col(c).cast("double"))
    df.repartition("data_year").write.mode("overwrite").partitionBy("data_year").parquet(f"{S}/partb_prov/")

def nppes():
    np_ = rd(f"{B}/nppes/2026-11/npidata.csv")
    keep = {
        "NPI": "npi", "Entity Type Code": "entity_type",
        "Provider Organization Name (Legal Business Name)": "org_name",
        "Provider Last Name (Legal Name)": "last_name", "Provider First Name": "first_name",
        "Provider Business Practice Location Address City Name": "prac_city",
        "Provider Business Practice Location Address State Name": "prac_state",
        "Provider Business Practice Location Address Postal Code": "prac_zip",
        "Authorized Official Last Name": "ao_last", "Authorized Official First Name": "ao_first",
        "Healthcare Provider Taxonomy Code_1": "taxonomy_1",
        "NPI Deactivation Date": "deact_date", "NPI Reactivation Date": "react_date",
    }
    missing = [k for k in keep if k not in np_.columns]
    print("NPPES columns not found:", missing, flush=True)
    df = np_.select([np_[k].alias(v) for k, v in keep.items() if k in np_.columns])
    if "prac_zip" in df.columns:
        df = df.withColumn("prac_zip5", F.substring("prac_zip", 1, 5))
    df.write.mode("overwrite").parquet(f"{S}/nppes/")
    clean(rd(f"{B}/nppes/2026-11/othername.csv")).write.mode("overwrite").parquet(f"{S}/nppes_othername/")
    clean(rd(f"{B}/nppes/2026-11/pl.csv")).write.mode("overwrite").parquet(f"{S}/nppes_pl/")
    clean(rd(f"{B}/nppes/2026-11/deactivated_npi.csv")).write.mode("overwrite").parquet(f"{S}/nppes_deactivated/")

def ppef():
    for f in ["enrollment", "reassignment", "practice_location", "secondary_specialty", "additional_npis"]:
        clean(rd(f"{B}/ppef/2026-Q4/{f}.csv")).write.mode("overwrite").parquet(f"{S}/ppef_{f}/")

def sunbiz():
    raw = spark.read.text(f"{B}/sunbiz/2026-Q4/").withColumn("len", F.length("value"))
    raw.filter(F.col("len") > 1440).write.mode("overwrite").parquet(f"{S}/rejects/sunbiz/")
    line = raw.filter(F.col("len") <= 1440).withColumn("value", F.rpad("value", 1440, " "))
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
        F.array(*blocks).alias("officers")).cache()
    ent.drop("officers").write.mode("overwrite").parquet(f"{S}/sunbiz_entity/")
    (ent.select("doc_number", F.explode("officers").alias("o")).select("doc_number", "o.*")
        .filter(F.col("name") != "").write.mode("overwrite").parquet(f"{S}/sunbiz_officer/"))
    ent.unpersist()

def leie():
    le = rd(f"{B}/leie/2026-11/updated.csv")
    le = (le.withColumn("NPI", F.when(F.col("NPI") != "0000000000", F.col("NPI")))
            .withColumn("excl_date", F.to_date("EXCLDATE", "yyyyMMdd")))
    clean(le).write.mode("overwrite").parquet(f"{S}/leie/")

for name, fn in [("silver_partb_prov", partb_prov), ("silver_nppes", nppes), ("silver_ppef", ppef),
                 ("silver_sunbiz", sunbiz), ("silver_leie", leie)]:
    step(name, fn)

print("\n=== ROW COUNTS ===", flush=True)
for t in ["partb_prov", "nppes", "nppes_othername", "nppes_pl", "nppes_deactivated", "ppef_enrollment",
          "ppef_reassignment", "sunbiz_entity", "sunbiz_officer", "rejects/sunbiz", "leie"]:
    print(t, spark.read.parquet(f"{S}/{t}/").count(), flush=True)
spark.read.parquet(f"{S}/sunbiz_officer/").groupBy("title").count().orderBy(F.desc("count")).show(12)
spark.read.parquet(f"{S}/sunbiz_entity/").groupBy("status").count().show()
print("=== STAGE TIMES (seconds) ===", T, flush=True)
(spark.createDataFrame(T, "stage string, seconds double").withColumn("config", F.lit("dev_4vcpu"))
     .coalesce(1).write.mode("append").option("header", True).csv("gs://medicare-db68ab09/results/stage_times/"))
