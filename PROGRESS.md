# Mortgage Odds — Progress so far

*CS-GY 6513 Big Data · Shahir (ka4121), Atheer (asa8396), Kavish (kr3565) · updated 2026-12-01*

**Goal:** use HMDA 2024–2025 mortgage data to (1) find what drives approval, (2) train a model that
predicts approval, and (3) build a website that shows a user their chance of approval and which
lenders approve people like them.

**Status:** Steps 1–5 of 8 done (data download, cleaning + 1M sample, MapReduce, analysis + charts, ML model). Next is MongoDB + website.

```
 1. Download raw data      ✅ done   ingest/download_hmda.sh
 2. Clean + 1M sample      ✅ done   etl/clean_sample.py
 3. MapReduce counts       ✅ done   mapreduce/mapper.py, mapreduce/reducer.py
 4. Spark SQL analysis     ✅ done   analysis/analysis.py, analysis/fetch_state_trends.py, analysis/make_charts.py
 5. MLlib model            ✅ done   model/train_model.py
 6. Export to MongoDB      ⬜ next
 7. Next.js website        ⬜        (can start now with mock data)
 8. Report + demo          ⬜
```

---

## Where everything lives

| What | Where |
|---|---|
| Cluster | NYU Dataproc, master node `nyu-dataproc-m` (log in with NYU NetID) |
| Data (raw + clean) | **HDFS** under `/user/kr3565_nyu_edu/hmda/` — never in GitHub (too big) |
| Code | This folder → goes into the team GitHub repo |
| Saved outputs for the report | `results/` |

HDFS paths (folders are readable by other users — teammates can read with the full `/user/kr3565_nyu_edu/...` path,
or copy them into their own HDFS home with `hdfs dfs -cp`):

```
hmda/raw/lar/year=2024/lar_2024.csv     12,229,298 rows  4.3 GB   loan applications (99 columns)
hmda/raw/lar/year=2025/lar_2025.csv     13,543,606 rows  4.8 GB
hmda/raw/ts/year=2024/ts_2024.csv            4,908 rows           lender names (join on lei)
hmda/raw/ts/year=2025/ts_2025.csv            4,782 rows
hmda/clean/sample_parquet/               1,000,680 rows  20 MB    cleaned sample, partitioned year/state_code
hmda/clean/sample_tsv/                   1,000,680 rows  58 MB    6-column text copy for MapReduce
hmda/mr/approval_counts/                                          MapReduce output
hmda/model/                                                       step 5 models, website formula, metrics (copies in results/model/)
hmda/analysis/<table>/                                            step 4 result tables (copies in results/analysis/*.csv)
```

---

## Step 1 — Download raw data ✅

- Source: official FFIEC HMDA Snapshot files, `https://files.ffiec.cfpb.gov/static-data/snapshot/<year>/`
  (`<year>_public_lar_csv.zip` and `<year>_public_ts_csv.zip`).
- `ingest/download_hmda.sh` runs **on the cluster**: downloads each zip, unzips it straight into HDFS, prints row counts.
- 25,772,904 application rows total — matches the "about 25.8 million" in our proposal.
- Gotcha fixed: the 2025 lender zip contained a hidden macOS junk file (`__MACOSX/...`) — the script now skips it.

## Step 2 — Clean + sample (PySpark) ✅

`etl/clean_sample.py`, run with `spark-submit`.

**Filters** (keep only the applicants our website is for):

| Filter | 2024 rows left | 2025 rows left |
|---|---:|---:|
| raw | 12,229,298 | 13,543,606 |
| approved or denied (`action_taken` 1, 2, 3) | 8,636,578 | 9,360,942 |
| home purchase (`loan_purpose` = 1) | 4,299,553 | 4,358,716 |
| buyer will live there (`occupancy_type` = 1) | 3,794,116 | 3,828,884 |
| 1–4 units | 3,794,029 | 3,828,780 |
| first mortgage (`lien_status` = 1) | 3,625,785 | 3,651,862 |
| not business / reverse mortgage / home-equity line | **3,595,903** | **3,618,414** |

**Label:** `approved = 1` if `action_taken` is 1 (originated) or 2 (approved, not accepted); `0` if 3 (denied).

**Cleaning:** text → numbers (`NA`/`Exempt` become null); debt-to-income grouped into
`<20%, 20-29%, 30-35%, 36-43%, 44-49%, 50-60%, >60%`; loan-to-value grouped into
`<=80%, 80-90%, 90-95%, 95-100%, >100%`; `loan_to_income` computed; lender names joined in by `lei` + year.
Note: HMDA `income` is in **thousands** of dollars (column `income_k`).

**Sample (professor's ~1M cap):** stratified by year × state × outcome with seed 42 →
**699,566 rows from 2024 (training)** + **301,114 from 2025 (testing)** = 1,000,680.
Approval rate sample vs full data: 85.67% vs 85.64% (2024), 86.09% vs 86.11% (2025) — the sample is representative.

**Columns kept only for analysis — must NOT be model inputs:** `denial_reason_1..4` (filled after the decision),
`derived_race`, `derived_ethnicity`, `derived_sex`, `applicant_age` (protected characteristics).
Interest rate, rate spread, loan costs, purchaser type etc. were dropped entirely (they give away the answer).

## Step 3 — MapReduce ✅

Hadoop streaming job: `mapper.py` emits `county|year|code` and `lender|year|lei|name` keys with
(1 application, approved 0/1); `reducer.py` sums them and is also used as the **combiner**.

- Totals check: lenders 1,000,680 applications (exact match), counties 986,593 (1.4% of rows lack a county),
  858,561 approved. 7,951 lender-year keys, 6,298 county-year keys.
- Biggest lenders: United Wholesale Mortgage (47,820 apps in 2024, 90.6% approved), Rocket Mortgage (85.7%),
  CrossCountry Mortgage (97.1%).

## Step 4 — Analysis (Spark SQL + HMDA API) ✅

- `analysis/analysis.py` (cluster, `spark-submit --deploy-mode client`): 13 tables → HDFS `hmda/analysis/`,
  copied to `results/analysis/*.csv`. Printed output: `results/step4_analysis_output.txt`.
- `analysis/fetch_state_trends.py` (laptop): 2021–2025 denial rate per state from the public HMDA Data Browser API
  → `results/analysis/q4_state_trend_api.csv`.
- `analysis/make_charts.py` (laptop, no installs needed) → **`results/analysis/charts.html`** (14 interactive Plotly charts;
  open in a browser, camera icon saves a PNG for the report/slides).

| Question | Answer from the data |
|---|---|
| Q1 What affects approval? | Income <$50k: 59% approved vs ~94% at $150k+. DTI >60%: 12%. Loans <$150k: 63%. Loan ≥5x income: 62%. VA 92% vs conventional 84%. Lowest states MS 72%, LA 74%, KY 78%; lowest counties mostly rural Kentucky. |
| Q2 What matters most? | DTI. Above 60% DTI approval is <25% at every LTV; LTV matters mainly above 100%. Denial reasons: DTI 39%, **credit history 36%** (not in HMDA → limit of our model), cash 16%. |
| Q3 Which lenders approve people like me? | `q3_lenders_by_segment.csv`: top 10 lenders per DTI × income group (50+ apps). Most big lenders approve 85–97%; manufactured-home lenders are far lower (21st Mortgage 29%, Vanderbilt 31%, Triad 45%). |
| Q4 Change since 2022? | National home-purchase denial rate 11.4% (2021) → 13.3% (2022) → 14.5% (2023) → 13.9% (2024) → 13.4% (2025). Our own Spark numbers on raw data: 14.46% / 13.94% (≈0.5 pt higher than the API, same trend — likely a different data version). Some MO/KY counties rose 10–16 pts from 2024 to 2025. |

## Step 5 — Approval model (Spark MLlib) ✅

`model/train_model.py` (cluster). Train = 2024 sample, test = 2025 sample. Output: `results/step5_model_output.txt`,
tables + website files in `results/model/`.

- **Rows:** dropped rows with missing/exempt DTI or LTV or missing income (decision 1) → 603,638 train, 257,888 test.
- **Inputs (71):** log income, log loan amount, loan-to-income, manufactured home (0/1), smoothed 2024 county approval
  rate, one-hot DTI range, LTV range, loan type, state. No lender, denial reasons, race, sex or age.
- **Models:** logistic regression and random forest (100 trees, depth 10).

| 2025 test | AUC | Precision (denials) | Recall (denials) |
|---|---:|---:|---:|
| Random forest (cutoff 0.20) | **0.795** | 0.61 | 0.45 |
| Logistic regression (cutoff 0.25) | 0.771 | 0.58 | 0.39 |
| Rule "deny if DTI > 60%" | – | 0.81 | 0.25 |
| Approve everyone | 0.5 | – | 0 (accuracy 90.9%) |

- **Calibration:** logistic regression's percentages match reality for the 92% of applicants it scores 80%+;
  random forest is too optimistic for risky applicants. → **Website uses logistic regression.**
- **Most important:** DTI > 60%, manufactured home, loan-to-income, loan type (VA/FHA higher).
- **Fairness check:** race is not an input, but the model over-predicts approval for Black applicants
  (87% predicted vs 82% actual), likely due to credit history it cannot see. Mention in the report.
- **Website files:** `results/model/lr_website.json` (intercept + coefficients + how to compute each input) and
  `results/model/county_rate.csv` (3,160 counties). Example: $100k income, $300k loan, DTI 36–43%, 20% down,
  Harris County TX → 94.7%; same with DTI > 60% → 16.9%.

---

## What we've learned so far (early findings)

1. **About 86% of applications are approved, 14% denied.** A model that approves everyone is already 86% "accurate",
   so we must report precision/recall for **denials** (as the proposal says).
2. **Debt-to-income only hurts above 50%:** approval is ~90–92% from 20% to 49% DTI, 77% at 50–60%, and **12% above 60%**.
3. **Surprise:** DTI *under* 20% has lower approval (78.6%) than 20–49% — likely unusual/unverifiable income.
4. **Loan-to-value matters less:** 93% approval with 20%+ down (LTV ≤ 80%), 81% when LTV > 100%.
5. **Manufactured-home lenders** (21st Mortgage 29%, Vanderbilt 30%, Triad 44% approval) are among the biggest
   lenders and approve far fewer applicants — they serve a different market.

---

## Open decisions for the team

1. **Missing DTI / LTV rows.** Rows where these are missing have only ~47–52% approval (lenders skip them when
   denying early). Website users always type values in, so a model would learn a pattern it can never use.
   *Proposal:* train the model on rows with DTI and LTV filled in; mention it in the report.
2. **Manufactured homes.** Should the website/model exclude them (or ask "manufactured home? yes/no")? Otherwise those
   lenders distort "lenders that approve people like you". The `derived_dwelling_category` column is still in raw data —
   would need adding to the clean script.
3. **Website inputs.** The model uses loan type (FHA/conventional/VA) and loan-to-value, so the form should also ask
   for **loan type** and **home price / down payment**, not only county, income, debts, loan amount.
4. **How the website gets predictions.** Simplest: store logistic-regression coefficients in MongoDB and compute the
   score in a Next.js API route. Alternative: precompute a grid of predictions.
5. **Lender ranking:** require a minimum number of applications (e.g. 50+) before showing a lender.

## Next steps & suggested split

| Who | Next task |
|---|---|
| Person C | Step 7 — Next.js form + results page using mock data now; MongoDB Atlas setup (step 6) |

---

## How to re-run anything (on the cluster)

```bash
bash ~/download_hmda.sh                                   # step 1 (skips files already in HDFS)
nohup spark-submit ~/clean_sample.py > ~/clean_log.txt 2>&1 &   # step 2
# step 3 (delete old output first: hdfs dfs -rm -r hmda/mr/approval_counts)
cd ~/mapreduce && hadoop jar /usr/lib/hadoop/hadoop-streaming.jar \
  -files mapper.py,reducer.py -mapper "python3 mapper.py" \
  -combiner "python3 reducer.py" -reducer "python3 reducer.py" \
  -input hmda/clean/sample_tsv -output hmda/mr/approval_counts
# step 4
cd ~/analysis && nohup spark-submit --deploy-mode client analysis.py > ~/analysis_log.txt 2>&1 &
# step 5
cd ~/model && nohup spark-submit --deploy-mode client train_model.py > ~/model_log.txt 2>&1 &
```

**Cluster tips**
- Run long jobs with `nohup ... &` so they survive a browser disconnect.
- On this cluster, `print()` output from Spark jobs does **not** appear in the nohup log. Read it with:
  `yarn logs -applicationId <application_id> -log_files stdout` (the id is in the log, `grep application_ ~/clean_log.txt`).
- `hdfs dfs -cat file | head` prints a harmless "Unable to write to output stream" — add `2>/dev/null`.
