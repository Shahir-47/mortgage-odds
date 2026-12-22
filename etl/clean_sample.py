"""
Step 2: clean the raw HMDA 2024 + 2025 data and draw a ~1M-row sample.

Usage (on the cluster):
    spark-submit clean_sample.py

Input  (HDFS, from step 1):
    hmda/raw/lar/year=2024|2025/*.csv   loan applications (~25.8M rows)
    hmda/raw/ts/year=2024|2025/*.csv    lender names
Output (HDFS):
    hmda/clean/sample_parquet/          ~1M cleaned rows, partitioned by year/state_code
    hmda/clean/sample_tsv/              small tab-separated copy for the MapReduce job (step 3)
"""
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

RAW_LAR = "hmda/raw/lar"
RAW_TS = "hmda/raw/ts"
OUT_PARQUET = "hmda/clean/sample_parquet"
OUT_TSV = "hmda/clean/sample_tsv"

TARGETS = {2024: 700000, 2025: 300000}   # rows per year, ~1M in total
SEED = 42                                # fixed seed -> same sample every run

spark = SparkSession.builder.appName("hmda-clean-sample").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def banner(title):
    print("\n" + "=" * 15 + " " + title + " " + "=" * 15, flush=True)


def num(c):
    """Text -> number. 'NA', 'Exempt', '' and anything non-numeric become null."""
    return F.when(F.col(c).rlike(r"^-?[0-9]+(\.[0-9]+)?$"), F.col(c).cast("double"))


# ---------------------------------------------------------------- 1. read raw
# Everything is read as text first: the data mixes numbers with 'NA', 'Exempt', '<20%'...
# escape='"' handles lender names like "Thompson Kane & Company, Inc".
lar = (spark.read.csv(RAW_LAR, header=True, inferSchema=False, quote='"', escape='"')
       .drop("year")                                   # partition folder name, replaced by activity_year
       .withColumn("year", F.col("activity_year").cast("int")))

# ---------------------------------------------------------------- 2. filters
# Keep decided applications to buy a home the applicant will live in (1-4 units, first lien).
filters = [
    ("approved or denied",          F.col("action_taken").isin("1", "2", "3")),
    ("home purchase",               F.col("loan_purpose") == "1"),
    ("buyer will live there",       F.col("occupancy_type") == "1"),
    ("1-4 units",                   F.col("total_units").isin("1", "2", "3", "4")),
    ("first mortgage (first lien)", F.col("lien_status") == "1"),
    ("not business purpose",        F.col("business_or_commercial_purpose") != "1"),
    ("not reverse mortgage",        F.col("reverse_mortgage") != "1"),
    ("not home-equity line",        F.col("open_end_line_of_credit") != "1"),
]

# Funnel: how many rows survive each filter, per year (one pass over the data).
cum = F.lit(True)
aggs = [F.count(F.lit(1)).alias("f0")]
for i, (_, cond) in enumerate(filters, start=1):
    cum = cum & F.coalesce(cond, F.lit(False))
    aggs.append(F.sum(F.when(cum, 1).otherwise(0)).alias("f%d" % i))
funnel = {r["year"]: r for r in lar.groupBy("year").agg(*aggs).collect()}

banner("FILTER FUNNEL (rows remaining after each filter)")
years = sorted(funnel)
print("%-32s" % "step" + "".join("%15s" % y for y in years))
labels = ["raw rows"] + [name for name, _ in filters]
for i, label in enumerate(labels):
    print("%-32s" % label + "".join("%15s" % format(funnel[y]["f%d" % i], ",") for y in years))

keep = F.lit(True)
for _, cond in filters:
    keep = keep & F.coalesce(cond, F.lit(False))
filtered = lar.filter(keep)

# ---------------------------------------------------------------- 3. clean columns
dti = F.col("debt_to_income_ratio")
dti_num = (F.when(dti == "<20%", 15.0)
           .when(dti == "20%-<30%", 25.0)
           .when(dti == "30%-<36%", 33.0)
           .when(dti == "50%-60%", 55.0)
           .when(dti == ">60%", 65.0)
           .when(dti.rlike(r"^[0-9]+$"), dti.cast("double")))       # exact 36..49
dti_bucket = (F.when(dti == "<20%", "<20%")
              .when(dti == "20%-<30%", "20-29%")
              .when(dti == "30%-<36%", "30-35%")
              .when(dti_num.between(36, 43), "36-43%")
              .when(dti_num.between(44, 49), "44-49%")
              .when(dti == "50%-60%", "50-60%")
              .when(dti == ">60%", ">60%")
              .when(dti == "Exempt", "Exempt")
              .otherwise("Missing"))

cltv = num("combined_loan_to_value_ratio")
ltv_bucket = (F.when(cltv <= 80, "<=80%")
              .when(cltv <= 90, "80-90%")
              .when(cltv <= 95, "90-95%")
              .when(cltv <= 100, "95-100%")
              .when(cltv > 100, ">100%")
              .when(F.col("combined_loan_to_value_ratio") == "Exempt", "Exempt")
              .otherwise("Missing"))

income_k = num("income")                       # HMDA income is in THOUSANDS of dollars
loan_amount = num("loan_amount")

clean = filtered.select(
    "year",
    F.col("action_taken").cast("int").alias("action_taken"),
    F.when(F.col("action_taken").isin("1", "2"), 1).otherwise(0).alias("approved"),  # label
    "lei",
    F.when(F.col("state_code") != "NA", F.col("state_code")).alias("state_code"),
    F.when(F.col("county_code") != "NA", F.col("county_code")).alias("county_code"),
    "derived_msa_md",
    # --- applicant / loan features (known BEFORE the decision) ---
    "loan_type",                     # 1 conventional, 2 FHA, 3 VA, 4 USDA
    loan_amount.alias("loan_amount"),
    num("loan_term").alias("loan_term"),
    num("property_value").alias("property_value"),
    cltv.alias("cltv"),
    ltv_bucket.alias("ltv_bucket"),
    income_k.alias("income_k"),
    F.when(income_k > 0, loan_amount / (income_k * 1000)).alias("loan_to_income"),
    dti.alias("dti_raw"),
    dti_num.alias("dti_num"),
    dti_bucket.alias("dti_bucket"),
    "conforming_loan_limit",
    "construction_method",
    "applicant_credit_score_type",
    "submission_of_application",
    "initially_payable_to_institution",
    num("tract_to_msa_income_percentage").alias("tract_to_msa_income_pct"),
    num("ffiec_msa_md_median_family_income").alias("msa_median_family_income"),
    # --- analysis only, never model inputs: denial reasons are recorded after the
    # decision, and race, ethnicity, sex and age are protected characteristics ---
    "denial_reason_1", "denial_reason_2", "denial_reason_3", "denial_reason_4",
    "derived_race", "derived_ethnicity", "derived_sex", "applicant_age",
)

# ---------------------------------------------------------------- 4. lender names
ts = (spark.read.csv(RAW_TS, header=True, inferSchema=False, quote='"', escape='"')
      .select(F.col("activity_year").cast("int").alias("year"), "lei",
              F.trim(F.col("respondent_name")).alias("lender_name"))
      .dropDuplicates(["year", "lei"]))
clean = clean.join(F.broadcast(ts), on=["year", "lei"], how="left")

# Stratum = year + state + outcome, so the sample keeps each state's share and approval rate.
clean = clean.withColumn(
    "stratum",
    F.concat_ws("_", F.col("year").cast("string"),
                F.coalesce(F.col("state_code"), F.lit("XX")),
                F.col("approved").cast("string")))
clean = clean.persist(StorageLevel.MEMORY_AND_DISK)

# ---------------------------------------------------------------- 5. stratified sample
strata = clean.groupBy("year", "stratum").count().collect()
year_total = {}
for r in strata:
    year_total[r["year"]] = year_total.get(r["year"], 0) + r["count"]
fractions = {r["stratum"]: min(1.0, TARGETS.get(r["year"], 0) / float(year_total[r["year"]]))
             for r in strata}

banner("SAMPLING")
for y in sorted(year_total):
    print("%s: %s clean rows -> target %s (fraction %.4f)"
          % (y, format(year_total[y], ","), format(TARGETS.get(y, 0), ","),
             min(1.0, TARGETS.get(y, 0) / float(year_total[y]))))

sample = clean.sampleBy("stratum", fractions, seed=SEED).drop("stratum")

(sample.repartition("year", "state_code")
       .write.mode("overwrite")
       .partitionBy("year", "state_code")
       .parquet(OUT_PARQUET))

# ---------------------------------------------------------------- 6. checks on the saved sample
s = spark.read.parquet(OUT_PARQUET).persist(StorageLevel.MEMORY_AND_DISK)

banner("SAMPLE vs FULL CLEAN DATA (approval rate should match)")
full_rate = {r["year"]: r["rate"] for r in
             clean.groupBy("year").agg(F.avg("approved").alias("rate")).collect()}
for r in s.groupBy("year").agg(F.count(F.lit(1)).alias("rows"),
                               F.avg("approved").alias("rate")).orderBy("year").collect():
    print("%s: sample rows %s | approval rate sample %.2f%% vs full %.2f%%"
          % (r["year"], format(r["rows"], ","), 100 * r["rate"], 100 * full_rate[r["year"]]))
print("TOTAL sample rows:", format(s.count(), ","))

banner("DEBT-TO-INCOME BUCKETS (approval rate)")
s.groupBy("dti_bucket").agg(F.count(F.lit(1)).alias("rows"),
                            F.round(100 * F.avg("approved"), 1).alias("approval_pct")) \
 .orderBy("dti_bucket").show(20, truncate=False)

banner("LOAN-TO-VALUE BUCKETS (approval rate)")
s.groupBy("ltv_bucket").agg(F.count(F.lit(1)).alias("rows"),
                            F.round(100 * F.avg("approved"), 1).alias("approval_pct")) \
 .orderBy("ltv_bucket").show(20, truncate=False)

banner("MISSING VALUES (% of sample rows)")
total = s.count()
miss = s.select([F.round(100 * F.sum(F.col(c).isNull().cast("int")) / total, 2).alias(c)
                 for c in ["state_code", "county_code", "income_k", "loan_amount",
                           "property_value", "cltv", "dti_num", "lender_name"]])
miss.show(truncate=False)

banner("FIRST 5 ROWS")
s.select("year", "state_code", "county_code", "lender_name", "approved", "loan_type",
         "loan_amount", "income_k", "dti_bucket", "ltv_bucket").show(5, truncate=30)

# ---------------------------------------------------------------- 7. small TSV for MapReduce
(s.select("year", "state_code", "county_code", "lei",
          F.regexp_replace(F.coalesce("lender_name", F.lit("")), r"[\t\n]", " ").alias("lender_name"),
          "approved")
  .coalesce(4)
  .write.mode("overwrite").option("sep", "\t").option("header", False)
  .csv(OUT_TSV))

banner("DONE")
print("Parquet sample :", OUT_PARQUET)
print("TSV for MapReduce:", OUT_TSV, "(columns: year, state_code, county_code, lei, lender_name, approved)")
spark.stop()
