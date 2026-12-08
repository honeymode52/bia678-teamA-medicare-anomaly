# Author: Halima Younus
# silver_partb_detail.py : CMS Part B by Provider and Service (the detail file), 2019 to 2024, bronze CSV to silver Parquet.
# First run as a notebook cell on medicare-dev during the Nov 8 to 11 silver phase (the "Part B detail" step of the runbook);
# saved here as a job script: SparkSession line added, bucket name filled in, logic unchanged. Result: 58,673,513 rows, 0 rejects,
# 3.27 GB Parquet, 290.4 s on 1 node, 4 vCPU.
#   - Each year is read separately and unioned by name, so a column-order change cannot shift values.
#   - Numbers are cast once; pay and pay_std (standardized) are added.
#   - Rows without an NPI, services or beneficiaries go to silver/rejects/partb_prov_svc/.
#   - Written partitioned by data_year and state, so gold reads one year at a time.
# Submit: gcloud dataproc jobs submit pyspark gs://medicare-db68ab09/code/jobs/silver_partb_detail.py --cluster=medicare-dev --region=us-central1
from functools import reduce
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("silver_partb_detail").getOrCreate()

B, S = "gs://medicare-db68ab09/bronze", "gs://medicare-db68ab09/silver"
num = ["Tot_Benes", "Tot_Srvcs", "Tot_Bene_Day_Srvcs", "Avg_Sbmtd_Chrg",
       "Avg_Mdcr_Alowd_Amt", "Avg_Mdcr_Pymt_Amt", "Avg_Mdcr_Stdzd_Amt"]
parts = [spark.read.option("header", True).csv(f"{B}/cms_partb_prov_svc/year={y}/")
              .withColumn("data_year", F.lit(y)) for y in range(2019, 2025)]
df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), parts)
for c in num:
    df = df.withColumn(c, F.col(c).cast("double"))
df = (df.withColumn("pay", F.col("Tot_Srvcs") * F.col("Avg_Mdcr_Pymt_Amt"))
        .withColumn("pay_std", F.col("Tot_Srvcs") * F.col("Avg_Mdcr_Stdzd_Amt"))
        .withColumnRenamed("Rndrng_Prvdr_State_Abrvtn", "state"))
ok = F.col("Rndrng_NPI").isNotNull() & F.col("Tot_Srvcs").isNotNull() & (F.col("Tot_Benes") > 0)
df.filter(~ok).write.mode("overwrite").parquet(f"{S}/rejects/partb_prov_svc/")
df.filter(ok).repartition("data_year", "state").write.mode("overwrite").partitionBy("data_year", "state").parquet(f"{S}/partb_prov_svc/")
