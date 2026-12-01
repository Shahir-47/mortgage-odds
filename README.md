# Mortgage Odds: Predicting Home Loan Approval

**CS-GY 6513 Big Data, NYU Tandon, Fall 2026.** Team: Shahir Ahmed, Atheer Alajmi, Kavish Rajpopat.

Buying a home usually starts with one question: *will a lender say yes?* This project uses about
**25.8 million mortgage applications** from the public U.S. Home Mortgage Disclosure Act (HMDA) data
(2024 and 2025) to:

1. find what drives approval (income, debts, loan size, location, loan type),
2. train a model that predicts the chance a home-purchase application is approved, and
3. build a website where a user enters their finances and sees their **approval odds** and the
   **lenders that most often approve people like them**.

> Live status, numbers and open team decisions: see **[PROGRESS.md](PROGRESS.md)**.
> New to the code? **[docs/CODE_GUIDE.md](docs/CODE_GUIDE.md)** explains every file line by line in plain English.
> Interactive charts: download and open **[results/analysis/charts.html](results/analysis/charts.html)** in a browser.

---

## Pipeline

```mermaid
flowchart LR
    A[FFIEC HMDA files<br/>2024 + 2025, 9 GB] -->|ingest/download_hmda.sh| B[(HDFS raw<br/>25.8M rows)]
    B -->|etl/clean_sample.py<br/>PySpark| C[(Clean 1M sample<br/>Parquet + TSV)]
    C -->|mapreduce/<br/>Hadoop streaming| D[(Counts by<br/>county / lender)]
    C --> E[analysis/analysis.py<br/>Spark SQL]
    D --> E
    F[HMDA Data Browser API<br/>2021-2025] -->|fetch_state_trends.py| E
    E -->|make_charts.py| G[charts.html<br/>Plotly]
    C --> H[Spark MLlib model<br/>train 2024 / test 2025]
    H --> I[(MongoDB)]
    E --> I
    I --> J[Next.js website]
```

| # | Step | Tool | Code | Status |
|---|---|---|---|---|
| 1 | Download raw HMDA data into HDFS | Bash, HDFS | [`ingest/download_hmda.sh`](ingest/download_hmda.sh) | ✅ |
| 2 | Clean, filter, 1M stratified sample | PySpark | [`etl/clean_sample.py`](etl/clean_sample.py) | ✅ |
| 3 | Approval counts by county and lender | Hadoop MapReduce (streaming) | [`mapreduce/`](mapreduce/) | ✅ |
| 4 | Answer the 4 research questions + charts | Spark SQL, HMDA API, Plotly | [`analysis/`](analysis/) | ✅ |
| 5 | Approval model (logistic regression + random forest) | Spark MLlib | [`model/train_model.py`](model/train_model.py) | ✅ |
| 6 | Store predictions / lender tables | MongoDB | | ⬜ |
| 7 | Website: approval odds + lender suggestions | Next.js | | ⬜ |
| 8 | Report + demo | | | ⬜ |

## Data

- **Source:** FFIEC HMDA Snapshot National Loan-Level Dataset,
  `https://files.ffiec.cfpb.gov/static-data/snapshot/<year>/` (LAR = applications, TS = lender names).
- **Raw size:** 12.2M (2024) + 13.5M (2025) application rows, 99 columns, about 9 GB of CSV.
- **Kept:** decided (approved or denied), home-purchase, owner-occupied, 1–4 unit, first-lien applications
  that are not business, reverse-mortgage or home-equity lines: 3.6M rows per year.
- **Sample:** the course caps us at about 1M rows, so we take a stratified sample (year × state × outcome, seed 42):
  **699,566 rows from 2024 (training)** and **301,114 rows from 2025 (testing)**. Its approval rate matches the
  full data within 0.05 points.
- **Label:** `approved = 1` if `action_taken` is 1 or 2, `0` if 3 (denied). About 86% of applications are approved.
- **Never used as model inputs:** denial reasons (recorded after the decision), interest rate and loan costs
  (only exist for approved loans), and race, ethnicity, sex and age (protected characteristics, used only for analysis).

Raw and cleaned data live **only in HDFS** (`/user/kr3565_nyu_edu/hmda/`), never in git. Small result tables
are kept in [`results/`](results/).

## Research questions and findings so far

| Question | Short answer (from step 4) |
|---|---|
| **Q1.** How likely is approval given income, debts, loan amount and location? | Under $50k income: 59% approved; $150k+: ~94%. Loans under $150k: 63%. Lowest-approval states: Mississippi 72%, Louisiana 74%, Kentucky 78%. |
| **Q2.** Which factors matter most? | **Debt-to-income (DTI).** About 91% approved at 20–49% DTI, 77% at 50–60%, **12% above 60%**. Denials most often cite DTI (39%) and credit history (36%). Credit scores are not in public HMDA, which limits any model. |
| **Q3.** Which lenders approve applicants like me? | Most large lenders approve 85–97%. Manufactured-home lenders (21st Mortgage 29%, Vanderbilt 31%, Triad 45%) approve far fewer. Top 10 lenders per DTI × income group: [`q3_lenders_by_segment.csv`](results/analysis/q3_lenders_by_segment.csv). |
| **Q4.** How have approval rates changed since 2022? | National home-purchase denial rate: 11.4% (2021) → 13.3% (2022) → 14.5% (2023) → 13.9% (2024) → 13.4% (2025). |

## Model results (step 5)

Trained on 2024, tested on 2025 applications it never saw. Random forest AUC **0.80**, logistic regression **0.77**
(0.5 = coin flip). Logistic regression's probabilities are better calibrated, so the website uses it
([`results/model/lr_website.json`](results/model/lr_website.json)). Details: [PROGRESS.md](PROGRESS.md).

## Repository layout

```
ingest/download_hmda.sh        step 1: download zips and stream them into HDFS
etl/clean_sample.py            step 2: filters, cleaning, lender-name join, 1M sample
mapreduce/mapper.py, reducer.py step 3: Hadoop streaming job (reducer is also the combiner)
analysis/analysis.py           step 4: Spark SQL tables for Q1-Q4 (runs on the cluster)
analysis/fetch_state_trends.py step 4: 2021-2025 state trends from the HMDA Data Browser API (runs anywhere)
analysis/make_charts.py        step 4: builds results/analysis/charts.html from the CSV tables (Python stdlib only)
model/train_model.py           step 5: logistic regression + random forest, metrics, website formula
docs/CODE_GUIDE.md             every file explained in plain English
results/                       saved job outputs and result tables used in the report
PROGRESS.md                    detailed status, numbers, open decisions, team split
```

## How to run

Everything except the chart and API scripts runs on the **NYU Dataproc** cluster (`nyu-dataproc-m`).
Copy the scripts to your home folder there first. Paths like `hmda/...` are relative to your HDFS home.

```bash
# 1. raw data -> HDFS (about 20 minutes; skips files already in HDFS)
bash download_hmda.sh

# 2. clean + 1M sample
nohup spark-submit clean_sample.py > clean_log.txt 2>&1 &

# 3. MapReduce counts (delete old output first: hdfs dfs -rm -r hmda/mr/approval_counts)
cd mapreduce && hadoop jar /usr/lib/hadoop/hadoop-streaming.jar \
  -files mapper.py,reducer.py -mapper "python3 mapper.py" \
  -combiner "python3 reducer.py" -reducer "python3 reducer.py" \
  -input hmda/clean/sample_tsv -output hmda/mr/approval_counts

# 4. analysis tables -> hdfs hmda/analysis/<table>/
cd ~/analysis && nohup spark-submit --deploy-mode client analysis.py > ~/analysis_log.txt 2>&1 &

# 5. model -> hdfs hmda/model/
cd ~/model && nohup spark-submit --deploy-mode client train_model.py > ~/model_log.txt 2>&1 &
```

On your laptop (Python 3, no extra packages):

```bash
python analysis/fetch_state_trends.py   # -> results/analysis/q4_state_trend_api.csv
python analysis/make_charts.py          # -> results/analysis/charts.html
```

**Cluster tips**
- Use `nohup ... &` for long jobs so they survive a closed browser tab.
- Add `--deploy-mode client` to `spark-submit` so `print()` output shows up in the log file.
  Otherwise read it with `yarn logs -applicationId <id> -log_files stdout`.
- Spark progress bars use `\r`. To read a log cleanly:
  `tr '\r' '\n' < log.txt | grep -v -e WARN -e INFO -e "\[Stage"`.

## Working together

Three people work in this repo, so nobody pushes straight to `main`:

1. `git checkout main && git pull`
2. `git checkout -b <name>/<topic>`
3. commit, `git push -u origin <name>/<topic>`, open a pull request
4. merge once GitHub shows no conflicts and checks pass

Line endings are forced to LF (`.gitattributes`) so scripts run on the Linux cluster.
