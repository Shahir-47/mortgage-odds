"""
Step 5: predict mortgage approval with Spark MLlib.

Usage (on the cluster):
    spark-submit --deploy-mode client train_model.py

Trained on 2024 and tested on 2025, so the test measures how well the model predicts the next year.
Two models: logistic regression (its formula is used by the website) and random forest (a non-linear comparison).

Inputs  (HDFS): hmda/clean/sample_parquet
Outputs (HDFS): hmda/model/lr, hmda/model/rf                saved Spark models
                hmda/model/lr_website.json                  intercept + coefficients for the website
                hmda/model/county_rate/                     county lookup table the website needs
                hmda/model/metrics/<table>/                 result tables (one CSV each)

Model inputs are limited to what a website visitor can provide: income, loan amount, debt-to-income range,
loan-to-value range (from home price and down payment), loan type, manufactured home yes/no, state, county.
Not used: lender, denial reasons, interest rate and costs, race, ethnicity, sex, age.
"""
import json
import math

from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

SAMPLE = "hmda/clean/sample_parquet"
OUT = "hmda/model"
SEED = 42
COUNTY_SMOOTHING = 50          # a county with few applications is pulled toward the overall rate

spark = SparkSession.builder.appName("hmda-model").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def banner(t):
    print("\n" + "=" * 12 + " " + t + " " + "=" * 12, flush=True)


def save(name, df, show=20):
    banner(name)
    df.show(show, truncate=False)
    df.coalesce(1).write.mode("overwrite").option("header", True).csv("%s/metrics/%s" % (OUT, name))


# ------------------------------------------------------------------ 1. rows the model can use
s = spark.read.parquet(SAMPLE)
total = s.groupBy("year").count().collect()
usable = s.filter(~F.col("dti_bucket").isin("Missing", "Exempt")
                  & ~F.col("ltv_bucket").isin("Missing", "Exempt")
                  & (F.col("income_k") > 0) & (F.col("loan_amount") > 0)
                  & F.col("loan_type").isNotNull() & F.col("state_code").isNotNull())

banner("ROWS USED (missing / exempt DTI or LTV and missing income are dropped)")
kept = {r["year"]: r["count"] for r in usable.groupBy("year").count().collect()}
for r in sorted(total, key=lambda r: r["year"]):
    print("%s: %s of %s rows kept (%.1f%%)" % (r["year"], format(kept.get(r["year"], 0), ","),
                                               format(r["count"], ","), 100.0 * kept.get(r["year"], 0) / r["count"]))

base = usable.select(
    F.col("year").cast("int").alias("year"), "approved", "state_code", "county_code",
    "dti_bucket", "ltv_bucket", "loan_type", "derived_race", "derived_sex",
    F.log1p("income_k").alias("log_income"),                                  # income in $ thousands
    F.log(F.col("loan_amount") / 1000.0).alias("log_loan"),                   # loan in $ thousands
    F.least(F.col("loan_to_income"), F.lit(10.0)).alias("loan_to_income"),    # cap extreme values
    F.when(F.col("construction_method") == "2", 1.0).otherwise(0.0).alias("manufactured"),
)
train0 = base.filter("year = 2024").cache()
test0 = base.filter("year = 2025").cache()

# ------------------------------------------------------------------ 2. county approval rate (from 2024 only)
overall = train0.agg(F.avg("approved")).first()[0]
county_rate = (train0.filter(F.col("county_code").isNotNull())
               .groupBy("county_code")
               .agg(F.count(F.lit(1)).alias("apps"), F.sum("approved").alias("approved"))
               .withColumn("county_rate", (F.col("approved") + COUNTY_SMOOTHING * overall)
                           / (F.col("apps") + COUNTY_SMOOTHING)))
county_rate.coalesce(1).write.mode("overwrite").option("header", True).csv(OUT + "/county_rate")


def add_county(df):
    return (df.join(F.broadcast(county_rate.select("county_code", "county_rate")), "county_code", "left")
              .fillna({"county_rate": overall}))


train0, test0 = add_county(train0), add_county(test0)

# ------------------------------------------------------------------ 3. one-hot columns with readable names
# The most common value of each category is the "reference" (all zeros), so every coefficient
# reads as "compared with the most common case".
CATS = ["dti_bucket", "ltv_bucket", "loan_type", "state_code"]
levels, reference = {}, {}
for c in CATS:
    counts = [(r[c], r["count"]) for r in train0.groupBy(c).count().collect()]
    reference[c] = max(counts, key=lambda x: x[1])[0]
    levels[c] = sorted(v for v, _ in counts if v != reference[c])

NUMERIC = ["log_income", "log_loan", "loan_to_income", "manufactured", "county_rate"]
onehot = [(c, v, "%s=%s" % (c, v)) for c in CATS for v in levels[c]]
FEATURES = NUMERIC + [name for _, _, name in onehot]


def add_onehot(df):
    return df.select("*", *[F.when(F.col(c) == v, 1.0).otherwise(0.0).alias(name) for c, v, name in onehot])


assembler = VectorAssembler(inputCols=FEATURES, outputCol="features")
train = assembler.transform(add_onehot(train0)).select("features", "approved", "derived_race", "derived_sex",
                                                       "dti_bucket").cache()
test = assembler.transform(add_onehot(test0)).select("features", "approved", "derived_race", "derived_sex",
                                                     "dti_bucket").cache()
print("\nfeatures: %d (%d numeric + %d one-hot); references: %s" % (len(FEATURES), len(NUMERIC), len(onehot),
                                                                     reference), flush=True)
print("train rows %s, test rows %s" % (format(train.count(), ","), format(test.count(), ",")), flush=True)

# ------------------------------------------------------------------ 4. train
lr = LogisticRegression(featuresCol="features", labelCol="approved", maxIter=100, regParam=0.001,
                        elasticNetParam=0.0).fit(train)
rf = RandomForestClassifier(featuresCol="features", labelCol="approved", numTrees=100, maxDepth=10,
                            subsamplingRate=0.8, seed=SEED).fit(train)
lr.write().overwrite().save(OUT + "/lr")
rf.write().overwrite().save(OUT + "/rf")


def scored(model, df):
    """Adds p_approve and p_deny (1 - p_approve). 'denied' is the positive class in the metrics."""
    return (model.transform(df)
                 .withColumn("p_approve", vector_to_array("probability")[1])
                 .withColumn("p_deny", 1 - F.col("p_approve"))
                 .withColumn("denied", (1 - F.col("approved")).cast("double"))
                 .select("approved", "denied", "p_approve", "p_deny", "derived_race", "derived_sex", "dti_bucket")
                 .cache())


def threshold_stats(df, t):
    """Denial = positive class. Predict 'denied' when p_deny >= t."""
    r = df.agg(
        F.sum(F.when((F.col("p_deny") >= t) & (F.col("denied") == 1), 1).otherwise(0)).alias("tp"),
        F.sum(F.when((F.col("p_deny") >= t) & (F.col("denied") == 0), 1).otherwise(0)).alias("fp"),
        F.sum(F.when((F.col("p_deny") < t) & (F.col("denied") == 1), 1).otherwise(0)).alias("fn"),
        F.count(F.lit(1)).alias("n")).first()
    tp, fp, fn, n = r["tp"], r["fp"], r["fn"], r["n"]
    prec = tp / float(tp + fp) if tp + fp else 0.0
    rec = tp / float(tp + fn) if tp + fn else 0.0
    f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
    return prec, rec, f1, (n - fp - fn) / float(n)


GRID = [round(0.05 * i, 2) for i in range(1, 20)]
auc_eval = BinaryClassificationEvaluator(labelCol="denied", rawPredictionCol="p_deny", metricName="areaUnderROC")
pr_eval = BinaryClassificationEvaluator(labelCol="denied", rawPredictionCol="p_deny", metricName="areaUnderPR")

rows, calib, groups = [], [], []
test_deny_rate = test.agg(F.avg(1 - F.col("approved"))).first()[0]
for name, model in [("logistic_regression", lr), ("random_forest", rf)]:
    tr, te = scored(model, train), scored(model, test)
    # pick the threshold with the best denial F1 on 2024 (training) data, then apply it unchanged to 2025
    best_t = max(GRID, key=lambda t: threshold_stats(tr, t)[2])
    for label, t in [("0.50", 0.5), ("best F1 on 2024 = %.2f" % best_t, best_t)]:
        p, r_, f1, acc = threshold_stats(te, t)
        rows.append((name, label, round(auc_eval.evaluate(te), 4), round(pr_eval.evaluate(te), 4),
                     round(p, 4), round(r_, 4), round(f1, 4), round(acc, 4)))
    calib.append(te.withColumn("model", F.lit(name))
                   .withColumn("bin", F.least(F.floor(F.col("p_approve") * 10), F.lit(9)))
                   .groupBy("model", "bin")
                   .agg(F.count(F.lit(1)).alias("apps"),
                        F.round(100 * F.avg("p_approve"), 2).alias("predicted_pct"),
                        F.round(100 * F.avg("approved"), 2).alias("actual_pct")))
    groups.append(te.withColumn("model", F.lit(name))
                    .groupBy("model", "derived_race")
                    .agg(F.count(F.lit(1)).alias("apps"),
                         F.round(100 * F.avg("approved"), 2).alias("actual_pct"),
                         F.round(100 * F.avg("p_approve"), 2).alias("predicted_pct")))

# baselines: "approve everyone", and a one-line rule "deny if DTI > 60%"
dti_rule = test.withColumn("denied", (1 - F.col("approved")).cast("double")) \
               .withColumn("p_deny", F.when(F.col("dti_bucket") == ">60%", 1.0).otherwise(0.0))
p, r_, f1, acc = threshold_stats(dti_rule, 0.5)
rows.append(("baseline: deny if DTI > 60%", "rule", None, None, round(p, 4), round(r_, 4), round(f1, 4), round(acc, 4)))
rows.append(("baseline: approve everyone", "rule", 0.5, round(test_deny_rate, 4), 0.0, 0.0, 0.0,
             round(1 - test_deny_rate, 4)))

cols = ["model", "threshold", "auc", "pr_auc_denied", "precision_denied", "recall_denied", "f1_denied", "accuracy"]
save("test_2025_metrics", spark.createDataFrame(rows, cols))
save("calibration_2025", calib[0].unionByName(calib[1]).orderBy("model", "bin"))
save("by_race_2025", groups[0].unionByName(groups[1]).orderBy("model", F.desc("apps")))

# ------------------------------------------------------------------ 5. what the models learned
coef = sorted(zip(FEATURES, lr.coefficients.toArray().tolist()), key=lambda x: -abs(x[1]))
save("lr_coefficients", spark.createDataFrame(
    [(f, round(c, 4), round(math.exp(c), 3)) for f, c in coef], ["feature", "coefficient", "odds_multiplier"]),
    show=30)
imp = sorted(zip(FEATURES, rf.featureImportances.toArray().tolist()), key=lambda x: -x[1])
save("rf_feature_importance", spark.createDataFrame(
    [(f, round(v, 4)) for f, v in imp], ["feature", "importance"]), show=20)

# ------------------------------------------------------------------ 6. formula for the website
website = {
    "model": "logistic regression, trained on HMDA 2024 home-purchase sample",
    "how_to_score": "z = intercept + sum(coefficient * feature); p_approve = 1 / (1 + exp(-z))",
    "numeric_features": {
        "log_income": "ln(1 + annual income in $ thousands)",
        "log_loan": "ln(loan amount in $ thousands)",
        "loan_to_income": "loan amount / annual income, capped at 10",
        "manufactured": "1 if manufactured home else 0",
        "county_rate": "look up county_code in county_rate table; if missing use overall_rate",
    },
    "categorical_features": {c: {"reference": reference[c], "levels": levels[c]} for c in CATS},
    "overall_rate": overall,
    "intercept": lr.intercept,
    "coefficients": dict(zip(FEATURES, lr.coefficients.toArray().tolist())),
}
spark.createDataFrame([(json.dumps(website, indent=1),)], ["value"]).coalesce(1) \
     .write.mode("overwrite").text(OUT + "/lr_website.json")

banner("DONE: models and tables saved under %s/" % OUT)
spark.stop()
