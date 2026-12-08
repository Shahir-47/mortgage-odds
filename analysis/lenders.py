# Q3 again, lenders that approve the most applicants like you
# run on the cluster with
#   spark-submit --deploy-mode client lenders.py
#
# fixes from the first Q3 table
#   - grouped by lei, so a lender that changed its name between 2024 and
#     2025 (Lennar) is one row instead of two
#   - manufactured homes get their own lists, so manufactured-home lenders
#     only show up for people buying a manufactured home
#   - builder-owned lenders are flagged and ranked in their own list
#   - lists per state and DTI range, so people see lenders in their state,
#     with the national lists (DTI x income) as the fallback
#
# writes hmda/lenders/lenders_state and hmda/lenders/lenders_national
# (one csv each) to your own HDFS home

import sys

from pyspark.sql import SparkSession

SAMPLE = "/user/kr3565_nyu_edu/hmda/clean/sample_parquet"
OUT = "hmda/lenders"

# for testing on a laptop, pass the sample folder and the output folder
if len(sys.argv) == 3:
    SAMPLE = sys.argv[1]
    OUT = sys.argv[2]

STATE_MIN_APPS = 20      # applications a lender needs in a state list
NATIONAL_MIN_APPS = 50   # applications a lender needs in a national list
SMOOTHING = 20           # used for the ranking score, explained below
TOP = 10                 # lenders kept per list

# progress bars off so the printed checks are easy to read
session_builder = SparkSession.builder.appName("hmda-lenders")
session_builder = session_builder.config("spark.ui.showConsoleProgress", "false")
spark = session_builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")
print("Spark version:", spark.version, flush=True)

sample = spark.read.parquet(SAMPLE)
sample.createOrReplaceTempView("sample")

# Lenders owned by a home builder or run as a joint venture with one. They
# mostly lend on homes their own builder sells, which is why their approval
# rates are close to 100%.
builder_rows = [
    ("5493004WMLN60ZJ2ON46", "PulteGroup"),
    ("549300KBWX4NV5Q1E376", "NVR (Ryan Homes)"),
    ("5493009BD405QQTMXO12", "Toll Brothers"),
    ("5493002QI2ILHHZH8D20", "KB Home"),
    ("549300PXL1KA5TOL2O82", "M/I Homes"),
    ("5493001SXWZ4OFP8Z903", "D.R. Horton"),
    ("549300H3IZO24NSOO931", "Lennar"),
    ("5493001F7QT2YW3K8D98", "DSLD Homes"),
    ("549300UI36AJZ0WZ4U93", "Taylor Morrison"),
    ("549300XECJ0294F1ZG19", "Mattamy Homes"),
    ("5493007VW2EU20PZYU97", "Century Communities"),
    ("549300TYV7NDBX6FUR63", "Dream Finders Homes"),
    ("5493004N9PMBSLEZOF16", "Hovnanian"),
    ("549300OQMU3ID8QA6M46", "Ashton Woods"),
    ("5493000YNV8IX4VD3X12", "Clayton Homes"),
]
builders = spark.createDataFrame(builder_rows, ["lei", "builder"])
builders.createOrReplaceTempView("builders")

# one name per lender, the one it used in its latest year
names = spark.sql("""
SELECT lei, max_by(lender_name, year) AS lender_name
FROM sample
WHERE lender_name IS NOT NULL
GROUP BY lei
""")
names.createOrReplaceTempView("names")

# applications we can place in a list (DTI has to be known)
apps = spark.sql("""
SELECT state_code, dti_bucket, lei, approved,
       CASE WHEN construction_method = '2' THEN 1 ELSE 0 END AS manufactured,
       CASE WHEN income_k IS NULL OR income_k <= 0 THEN NULL
            WHEN income_k < 50 THEN '<$50k'
            WHEN income_k < 75 THEN '$50-75k'
            WHEN income_k < 100 THEN '$75-100k'
            WHEN income_k < 150 THEN '$100-150k'
            WHEN income_k < 250 THEN '$150-250k'
            ELSE '$250k+' END AS income_band
FROM sample
WHERE dti_bucket NOT IN ('Missing', 'Exempt')
""")
apps.cache()
apps.createOrReplaceTempView("apps")

# the ranking score is a smoothed approval rate
#   score = (approved + SMOOTHING * segment rate) / (apps + SMOOTHING)
# so a lender with 20 out of 20 approved doesn't automatically beat one with
# 480 out of 500. small lenders get pulled toward the segment's rate.
#
# every segment gets a row even if no lender passed the minimum, so the
# website can still show that segment's approval rate
LISTS_SQL = """
WITH segments AS (
  SELECT {seg}, COUNT(*) AS segment_apps, AVG(approved) AS segment_rate
  FROM apps
  WHERE {where}
  GROUP BY {seg}
),
lenders AS (
  SELECT {seg}, lei, COUNT(*) AS apps, SUM(approved) AS approved
  FROM apps
  WHERE {where}
  GROUP BY {seg}, lei
  HAVING COUNT(*) >= {min_apps}
),
scored AS (
  SELECT {seg}, l.lei, COALESCE(n.lender_name, l.lei) AS lender_name, b.builder,
         l.apps, l.approved,
         (l.approved + {smoothing} * s.segment_rate) / (l.apps + {smoothing}) AS score
  FROM lenders l
  JOIN segments s USING ({seg})
  LEFT JOIN names n ON l.lei = n.lei
  LEFT JOIN builders b ON l.lei = b.lei
),
ranked AS (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY {seg}, builder IS NOT NULL
                            ORDER BY score DESC, apps DESC, lei) AS lender_rank
  FROM scored
)
SELECT {seg}, s.segment_apps, ROUND(100 * s.segment_rate, 2) AS segment_approval_pct,
       r.lender_rank, r.lei, r.lender_name, r.builder, r.apps, r.approved,
       ROUND(100 * r.approved / r.apps, 2) AS approval_pct, ROUND(r.score, 4) AS score
FROM segments s
LEFT JOIN (SELECT * FROM ranked WHERE lender_rank <= {top}) r USING ({seg})
ORDER BY {seg}, r.builder IS NOT NULL, r.lender_rank
"""

state_sql = LISTS_SQL.format(seg="state_code, dti_bucket, manufactured",
                             where="state_code IS NOT NULL",
                             min_apps=STATE_MIN_APPS, smoothing=SMOOTHING, top=TOP)
state_lists = spark.sql(state_sql)
state_lists.cache()
state_lists.createOrReplaceTempView("state_lists")

national_sql = LISTS_SQL.format(seg="dti_bucket, income_band, manufactured",
                                where="income_band IS NOT NULL",
                                min_apps=NATIONAL_MIN_APPS, smoothing=SMOOTHING, top=TOP)
national_lists = spark.sql(national_sql)
national_lists.cache()
national_lists.createOrReplaceTempView("national_lists")


def save_csv(table, name):
    # one csv file with a header. escape='"' doubles quotes inside names,
    # which is what Python's csv module expects when the loader reads it
    one_file = table.coalesce(1)
    writer = one_file.write.mode("overwrite")
    writer = writer.option("header", True)
    writer = writer.option("escape", '"')
    writer.csv(OUT + "/" + name)


save_csv(state_lists, "lenders_state")
save_csv(national_lists, "lenders_national")


def show(title, sql, rows=20):
    print("\n========== " + title + " ==========", flush=True)
    result = spark.sql(sql)
    result.show(rows, truncate=False)


show("ROWS AND SEGMENTS", """
SELECT 'state' AS lists, COUNT(*) AS rows_in_csv,
       COUNT(DISTINCT state_code, dti_bucket, manufactured) AS segments,
       COUNT(lei) AS lender_rows
FROM state_lists
UNION ALL
SELECT 'national', COUNT(*), COUNT(DISTINCT dti_bucket, income_band, manufactured), COUNT(lei)
FROM national_lists
""")

# no lender should show up twice in the same list
show("LENDERS LISTED TWICE IN ONE SEGMENT (should be 0)", """
SELECT
  (SELECT COUNT(*) FROM (
     SELECT state_code, dti_bucket, manufactured, lei
     FROM state_lists WHERE lei IS NOT NULL
     GROUP BY state_code, dti_bucket, manufactured, lei
     HAVING COUNT(*) > 1)) AS state_repeats,
  (SELECT COUNT(*) FROM (
     SELECT dti_bucket, income_band, manufactured, lei
     FROM national_lists WHERE lei IS NOT NULL
     GROUP BY dti_bucket, income_band, manufactured, lei
     HAVING COUNT(*) > 1)) AS national_repeats
""")

# how often the website can use the state list (3+ regular lenders)
show("SITE-BUILT STATE LISTS WITH 3+ REGULAR LENDERS (out of 7 DTI ranges)", """
SELECT state_code,
       SUM(CASE WHEN regular >= 3 THEN 1 ELSE 0 END) AS ranges_with_3_plus,
       SUM(segment_apps) AS apps
FROM (
  SELECT state_code, dti_bucket, MAX(segment_apps) AS segment_apps,
         SUM(CASE WHEN lei IS NOT NULL AND builder IS NULL THEN 1 ELSE 0 END) AS regular
  FROM state_lists WHERE manufactured = 0
  GROUP BY state_code, dti_bucket
)
GROUP BY state_code ORDER BY apps DESC
""", rows=60)

show("EXAMPLE: NEW JERSEY, DTI 36-43%, SITE-BUILT", """
SELECT lender_rank, lender_name, builder, apps, approval_pct, score,
       segment_apps, segment_approval_pct
FROM state_lists
WHERE state_code = 'NJ' AND dti_bucket = '36-43%' AND manufactured = 0
ORDER BY builder IS NOT NULL, lender_rank
""")

show("OLD TRIAD CASE: DTI UNDER 20%, INCOME UNDER $50K (national)", """
SELECT manufactured, lender_rank, lender_name, builder, apps, approval_pct, segment_approval_pct
FROM national_lists
WHERE dti_bucket = '<20%' AND income_band = '<$50k'
ORDER BY manufactured, builder IS NOT NULL, lender_rank
""")

show("LENNAR: ONE ROW PER LIST NOW (national)", """
SELECT dti_bucket, income_band, manufactured, lender_rank, lender_name, apps, approval_pct
FROM national_lists
WHERE lei = '549300H3IZO24NSOO931'
ORDER BY dti_bucket, income_band
""")

show("BUILDER LENDERS FOUND (number of lists they're in)", """
SELECT builder, lender_name,
       SUM(CASE WHEN lists = 'state' THEN 1 ELSE 0 END) AS state_lists,
       SUM(CASE WHEN lists = 'national' THEN 1 ELSE 0 END) AS national_lists
FROM (
  SELECT 'state' AS lists, builder, lender_name FROM state_lists WHERE builder IS NOT NULL
  UNION ALL
  SELECT 'national', builder, lender_name FROM national_lists WHERE builder IS NOT NULL
)
GROUP BY builder, lender_name ORDER BY builder
""")

print("\nDONE: csv files saved under " + OUT + "/", flush=True)
spark.stop()
