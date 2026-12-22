"""
Step 4: answer the four research questions with Spark SQL.

Usage (on the cluster):
    spark-submit --deploy-mode client analysis.py

Inputs (HDFS):
    hmda/clean/sample_parquet      1M-row cleaned sample (step 2)
    hmda/mr/approval_counts        MapReduce counts by county / lender (step 3)
    hmda/raw/lar                   full raw data (only for the Q4 county change + API cross-check)
Outputs (HDFS): one small CSV per table under hmda/analysis/<table_name>/
"""
from pyspark.sql import SparkSession

SAMPLE = "hmda/clean/sample_parquet"
MR_OUT = "hmda/mr/approval_counts"
RAW_LAR = "hmda/raw/lar"
OUT = "hmda/analysis"

spark = SparkSession.builder.appName("hmda-analysis").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def save(name, sql, show=12):
    """Run a Spark SQL query, print the first rows, save it as one CSV file."""
    df = spark.sql(sql)
    print("\n" + "=" * 12 + " " + name + " " + "=" * 12, flush=True)
    df.show(show, truncate=40)
    df.coalesce(1).write.mode("overwrite").option("header", True).csv("%s/%s" % (OUT, name))
    return df


# ------------------------------------------------------------------ views
spark.read.parquet(SAMPLE).createOrReplaceTempView("s")

# Bands used by several questions (income is in thousands of dollars)
spark.sql("""
SELECT *,
  CASE WHEN income_k IS NULL OR income_k <= 0 THEN 'Missing'
       WHEN income_k < 50  THEN '1: <$50k'
       WHEN income_k < 75  THEN '2: $50-75k'
       WHEN income_k < 100 THEN '3: $75-100k'
       WHEN income_k < 150 THEN '4: $100-150k'
       WHEN income_k < 250 THEN '5: $150-250k'
       ELSE '6: $250k+' END AS income_band,
  CASE WHEN loan_amount < 150000 THEN '1: <$150k'
       WHEN loan_amount < 250000 THEN '2: $150-250k'
       WHEN loan_amount < 350000 THEN '3: $250-350k'
       WHEN loan_amount < 500000 THEN '4: $350-500k'
       WHEN loan_amount < 750000 THEN '5: $500-750k'
       ELSE '6: $750k+' END AS loan_band,
  CASE WHEN loan_to_income IS NULL THEN 'Missing'
       WHEN loan_to_income < 2 THEN '1: <2x'
       WHEN loan_to_income < 3 THEN '2: 2-3x'
       WHEN loan_to_income < 4 THEN '3: 3-4x'
       WHEN loan_to_income < 5 THEN '4: 4-5x'
       ELSE '5: 5x+' END AS lti_band,
  CASE dti_bucket WHEN '<20%' THEN '1: <20%'   WHEN '20-29%' THEN '2: 20-29%'
                  WHEN '30-35%' THEN '3: 30-35%' WHEN '36-43%' THEN '4: 36-43%'
                  WHEN '44-49%' THEN '5: 44-49%' WHEN '50-60%' THEN '6: 50-60%'
                  WHEN '>60%' THEN '7: >60%'    ELSE '8: ' || dti_bucket END AS dti_order,
  CASE ltv_bucket WHEN '<=80%' THEN '1: <=80%'  WHEN '80-90%' THEN '2: 80-90%'
                  WHEN '90-95%' THEN '3: 90-95%' WHEN '95-100%' THEN '4: 95-100%'
                  WHEN '>100%' THEN '5: >100%'  ELSE '6: ' || ltv_bucket END AS ltv_order,
  CASE loan_type WHEN '1' THEN 'Conventional' WHEN '2' THEN 'FHA'
                 WHEN '3' THEN 'VA' WHEN '4' THEN 'USDA' END AS loan_type_name
FROM s
""").createOrReplaceTempView("a")

# MapReduce output: key \t applications \t approved, key = county|year|code or lender|year|lei|name
(spark.read.option("sep", "\t").csv(MR_OUT)
      .toDF("key", "apps", "approved")
      .createOrReplaceTempView("mr_raw"))
spark.sql("""
SELECT p[0] AS kind, CAST(p[1] AS INT) AS year, p[2] AS code,
       CASE WHEN size(p) > 3 THEN p[3] END AS lender_name,      -- county keys have no name
       CAST(apps AS INT) AS apps, CAST(approved AS INT) AS approved
FROM (SELECT split(key, '\\\\|') AS p, apps, approved FROM mr_raw)
""").createOrReplaceTempView("mr")

RATE = "COUNT(*) AS apps, SUM(approved) AS approved, ROUND(100 * AVG(approved), 2) AS approval_pct"

# ================================================================== Q1
# How likely is approval, based on income, debts, loan amount and county?
for col, name in [("income_band", "q1_by_income"), ("loan_band", "q1_by_loan_amount"),
                  ("lti_band", "q1_by_loan_to_income"), ("dti_order", "q1_by_dti"),
                  ("loan_type_name", "q1_by_loan_type")]:
    save(name, "SELECT %s AS band, %s FROM a GROUP BY %s ORDER BY band" % (col, RATE, col))

save("q1_by_state", """
SELECT state_code, %s FROM a WHERE state_code IS NOT NULL
GROUP BY state_code ORDER BY approval_pct
""" % RATE)

# County table straight from the MapReduce output (both years combined)
save("q1_by_county_mr", """
SELECT code AS county_code, SUM(apps) AS apps, SUM(approved) AS approved,
       ROUND(100 * SUM(approved) / SUM(apps), 2) AS approval_pct
FROM mr WHERE kind = 'county'
GROUP BY code HAVING SUM(apps) >= 30
ORDER BY approval_pct
""")

# ================================================================== Q2
# Which factors matter most? DTI x LTV grid, plus why denied applications were denied.
save("q2_dti_ltv_grid", """
SELECT dti_order AS dti, ltv_order AS ltv, %s FROM a
WHERE dti_bucket NOT IN ('Missing', 'Exempt') AND ltv_bucket NOT IN ('Missing', 'Exempt')
GROUP BY dti_order, ltv_order ORDER BY dti, ltv
""" % RATE, show=40)

REASONS = [("1", "Debt-to-income ratio"), ("2", "Employment history"), ("3", "Credit history"),
           ("4", "Collateral"), ("5", "Insufficient cash"), ("6", "Unverifiable information"),
           ("7", "Application incomplete"), ("8", "Mortgage insurance denied"), ("9", "Other")]
cols = "denial_reason_1, denial_reason_2, denial_reason_3, denial_reason_4"
union = " UNION ALL ".join(
    "SELECT '%s' AS reason, SUM(CASE WHEN '%s' IN (%s) THEN 1 ELSE 0 END) AS denials_citing, "
    "COUNT(*) AS total_denials FROM a WHERE approved = 0" % (label, code, cols)
    for code, label in REASONS)
save("q2_denial_reasons", """
SELECT reason, denials_citing, total_denials,
       ROUND(100 * denials_citing / total_denials, 2) AS pct_of_denials
FROM (%s) ORDER BY denials_citing DESC
""" % union)

# ================================================================== Q3
# Which lenders most often approve applicants with similar finances?
# Segment = DTI range x income band; lenders need >= 50 applications in the segment.
save("q3_lenders_by_segment", """
SELECT * FROM (
  SELECT dti_order AS dti, income_band, lender_name, lei, %s,
         ROW_NUMBER() OVER (PARTITION BY dti_order, income_band
                            ORDER BY AVG(approved) DESC, COUNT(*) DESC) AS rank_in_segment
  FROM a
  WHERE dti_bucket NOT IN ('Missing', 'Exempt') AND income_band <> 'Missing'
  GROUP BY dti_order, income_band, lender_name, lei
  HAVING COUNT(*) >= 50
) WHERE rank_in_segment <= 10
ORDER BY dti, income_band, rank_in_segment
""" % RATE, show=20)

# Overall lender approval rates from the MapReduce output (both years, >= 500 applications)
save("q3_lenders_overall_mr", """
SELECT code AS lei, MAX(lender_name) AS lender_name, SUM(apps) AS apps, SUM(approved) AS approved,
       ROUND(100 * SUM(approved) / SUM(apps), 2) AS approval_pct
FROM mr WHERE kind = 'lender'
GROUP BY code HAVING SUM(apps) >= 500
ORDER BY apps DESC
""", show=15)

# ================================================================== Q4
# How have approval rates changed since 2022? (2021-2025 state trend comes from the API,
# fetch_state_trends.py.) This section cross-checks the API definition on the raw data and computes
# the 2024 -> 2025 change per county from the full raw data, not the sample.
(spark.read.csv(RAW_LAR, header=True, inferSchema=False, quote='"', escape='"')
      .createOrReplaceTempView("raw"))
spark.sql("""
SELECT CAST(activity_year AS INT) AS year, state_code, county_code,
       CASE WHEN action_taken = '3' THEN 1 ELSE 0 END AS denied
FROM raw WHERE loan_purpose = '1' AND action_taken IN ('1', '2', '3')
""").cache().createOrReplaceTempView("hp")      # same definition as the API

save("q4_api_crosscheck_raw", """
SELECT year, COUNT(*) AS decided, SUM(denied) AS denied, ROUND(100 * AVG(denied), 2) AS denial_pct
FROM hp GROUP BY year ORDER BY year
""")

save("q4_county_change_2024_2025", """
SELECT c24.county_code, c24.state_code,
       c24.decided AS decided_2024, c25.decided AS decided_2025,
       c24.denial_pct AS denial_pct_2024, c25.denial_pct AS denial_pct_2025,
       ROUND(c25.denial_pct - c24.denial_pct, 2) AS change_pts
FROM (SELECT county_code, MAX(state_code) AS state_code, COUNT(*) AS decided,
             ROUND(100 * AVG(denied), 2) AS denial_pct
      FROM hp WHERE year = 2024 AND county_code <> 'NA' GROUP BY county_code) c24
JOIN (SELECT county_code, COUNT(*) AS decided, ROUND(100 * AVG(denied), 2) AS denial_pct
      FROM hp WHERE year = 2025 AND county_code <> 'NA' GROUP BY county_code) c25
  ON c24.county_code = c25.county_code
WHERE c24.decided >= 200 AND c25.decided >= 200
ORDER BY change_pts DESC
""")

print("\n=== DONE: tables saved under %s/ ===" % OUT, flush=True)
spark.stop()
