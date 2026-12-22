# Mortgage Odds: Predicting Home Loan Approval

**CS-GY 6513 Big Data, NYU Tandon, Fall 2026.** Team: Shahir Ahmed, Atheer Alajmi, Kavish Rajpopat.

If you've ever thought about buying a home, the first thing you wonder is: *will a bank actually give me
the loan?* We wanted to answer that with real data. The U.S. government publishes every mortgage
application lenders receive (the HMDA data), so we took about **25.8 million applications** from 2024 and
2025 and used them to:

1. figure out what actually drives approval (income, debts, loan size, location, loan type),
2. train a model that predicts your chance of getting approved for a home-purchase loan, and
3. build a website where you type in your finances and see your **approval odds** and the
   **lenders that most often say yes to people like you**.

> Our charts: download **[results/analysis/charts.html](results/analysis/charts.html)** and open it in a browser.

---

## How it fits together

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
    C -->|analysis/lenders.py| L[Lender lists<br/>state + national]
    H -->|db/load_mongo.py| I[(MongoDB Atlas)]
    L -->|db/load_mongo.py| I
    K[Census county names] --> I
    I --> J[Next.js website]
```

| # | Step | Tool | Code |
|---|---|---|---|
| 1 | Download the raw HMDA data into HDFS | Bash, HDFS | [`ingest/download_hmda.sh`](ingest/download_hmda.sh) |
| 2 | Clean it and take a 1M-row sample | PySpark | [`etl/clean_sample.py`](etl/clean_sample.py) |
| 3 | Count approvals by county and lender | Hadoop MapReduce (streaming) | [`mapreduce/`](mapreduce/) |
| 4 | Answer our 4 research questions + charts | Spark SQL, HMDA API, Plotly | [`analysis/`](analysis/) |
| 5 | Approval model (logistic regression + random forest) | Spark MLlib | [`model/train_model.py`](model/train_model.py) |
| 6 | Load the model, county rates and lender lists into MongoDB | MongoDB Atlas, pymongo | [`db/`](db/) |
| 7 | Website: approval odds + lender suggestions | Next.js, MongoDB driver | [`web/`](web/) |

## The data

- **Where it comes from:** the FFIEC HMDA Snapshot National Loan-Level Dataset,
  `https://files.ffiec.cfpb.gov/static-data/snapshot/<year>/`. The LAR files are the applications and the
  TS files give us lender names.
- **How big:** 12.2M (2024) + 13.5M (2025) applications, 99 columns, about 9 GB of CSV.
- **What we kept:** applications that got a yes or no decision, for buying a home the person will live in,
  1–4 units, first lien, and not business loans, reverse mortgages or home-equity lines. That leaves about
  3.6M rows per year.
- **Our sample:** the course caps us at about 1M rows, so we took a stratified sample (by year, state and
  outcome, seed 42): **699,566 rows from 2024 to train on** and **301,114 rows from 2025 to test on**.
  Its approval rate matches the full data within 0.05 points.
- **What we predict:** `approved = 1` if `action_taken` is 1 or 2, and `0` if it's 3 (denied).
  About 86% of applications get approved.
- **What we deliberately left out of the model:** denial reasons (those are written after the decision),
  interest rate and loan costs (they only exist for approved loans), and race, ethnicity, sex and age
  (we only use those to check the model for fairness).

The raw and cleaned data live **only in HDFS** (`/user/kr3565_nyu_edu/hmda/`), never in git. We keep the small
result tables in [`results/`](results/).

## What we found

| Question | Answer |
|---|---|
| **Q1.** How likely is approval given income, debts, loan amount and location? | If you earn under $50k, about 59% of applications get approved; at $150k+, about 94%. Loans under $150k: 63%. The hardest states were Mississippi (72%), Louisiana (74%) and Kentucky (78%). |
| **Q2.** Which factors matter most? | **Debt-to-income (DTI)**, by far. About 91% get approved at 20–49% DTI, 77% at 50–60%, and only **12% above 60%**. When lenders deny, they most often cite DTI (39%) and credit history (36%). Credit scores aren't in the public data, which limits any model. |
| **Q3.** Which lenders approve people like me? | Most big lenders approve 85–97%. Manufactured-home lenders approve far fewer (21st Mortgage 29%, Vanderbilt 31%, Triad 45%), so manufactured homes get their own lists. The website's lists come from [`analysis/lenders.py`](analysis/lenders.py): the top 10 lenders for each state and DTI range ([`lenders_state.csv`](results/analysis/lenders_state.csv)), and national lists by DTI and income ([`lenders_national.csv`](results/analysis/lenders_national.csv)) for when a state has fewer than 3. Lenders owned by home builders (Lennar, D.R. Horton and 13 others) are listed separately. |
| **Q4.** How have approval rates changed since 2022? | The national home-purchase denial rate went 11.7% (2021) → 13.5% (2022) → 15.0% (2023) → 14.4% (2024) → 13.9% (2025), from the HMDA API's nationwide numbers (denied ÷ approved + denied). Our own Spark numbers on the raw 2024 and 2025 files match: 14.46% and 13.94%. |

## How good is our model? (step 5)

We trained on 2024 and tested on 2025 applications the model had never seen. The random forest scored an AUC
of **0.80** and logistic regression **0.77** (0.5 would be a coin flip). Logistic regression gives more honest
probabilities, so that's the one the website uses
([`results/model/lr_website.json`](results/model/lr_website.json)).

| 2025 test set (257,888 applications) | AUC | Precision (denials) | Recall (denials) | Accuracy |
|---|---:|---:|---:|---:|
| Random forest | **0.795** | 0.61 | 0.45 | 92.4% |
| Logistic regression | 0.771 | 0.58 | 0.39 | 91.9% |
| Rule: deny if DTI > 60% | – | 0.81 | 0.25 | 92.6% |
| Approve everyone | 0.5 | – | 0 | 90.9% |

- **Training data:** 603,638 applications from 2024, after dropping rows with missing DTI, LTV or income.
- **Why not just accuracy:** about 91% of these applications are approved, so approving everyone already looks
  accurate. We judge the models by AUC and by how well they catch denials.
- **Fairness check:** race is never an input, but the model predicts 87% approval for Black applicants when 82%
  were approved. The likely reason is credit history, which public HMDA data doesn't include.

## What's in this repo

```
ingest/download_hmda.sh        step 1: download the zips and stream them into HDFS
etl/clean_sample.py            step 2: filters, cleaning, lender-name join, 1M sample
mapreduce/mapper.py, reducer.py step 3: Hadoop streaming job (the reducer doubles as the combiner)
analysis/analysis.py           step 4: Spark SQL tables for Q1-Q4 (runs on the cluster)
analysis/fetch_state_trends.py step 4: 2021-2025 state trends from the HMDA Data Browser API (runs anywhere)
analysis/make_charts.py        step 4: builds results/analysis/charts.html from the CSV tables (plain Python)
analysis/lenders.py            step 4: Q3 lender lists per state and DTI range, used by the website (runs on the cluster)
model/train_model.py           step 5: logistic regression + random forest, metrics, website formula
db/load_mongo.py               step 6: loads the model, counties and lender lists into MongoDB Atlas
db/check_mongo.py              step 6: runs the website's lookups against MongoDB and checks the model math
web/                           step 7: Next.js website (form, approval estimate, lender lists)
results/                       saved outputs and result tables
```

## Running it yourself

Most of this runs on the **NYU Dataproc** cluster (`nyu-dataproc-m`); only the chart, API and MongoDB scripts
run on a laptop. Put the scripts in your home folder on the cluster first. Paths like `hmda/...` are relative to
your HDFS home.

```bash
# 1. raw data -> HDFS (about 20 minutes; skips files that are already there)
bash download_hmda.sh

# 2. clean + 1M sample
nohup spark-submit clean_sample.py > clean_log.txt 2>&1 &

# 3. MapReduce counts (delete the old output first: hdfs dfs -rm -r hmda/mr/approval_counts)
cd mapreduce && hadoop jar /usr/lib/hadoop/hadoop-streaming.jar \
  -files mapper.py,reducer.py -mapper "python3 mapper.py" \
  -combiner "python3 reducer.py" -reducer "python3 reducer.py" \
  -input hmda/clean/sample_tsv -output hmda/mr/approval_counts

# 4. analysis tables -> hdfs hmda/analysis/<table>/
cd ~/analysis && nohup spark-submit --deploy-mode client analysis.py > ~/analysis_log.txt 2>&1 &

# 5. model -> hdfs hmda/model/
cd ~/model && nohup spark-submit --deploy-mode client train_model.py > ~/model_log.txt 2>&1 &

# Q3 lender lists -> hdfs hmda/lenders/, then merge each into one CSV to copy into results/analysis/
cd ~/analysis && spark-submit --deploy-mode client lenders.py
rm -f lenders_state.csv lenders_national.csv .lenders_state.csv.crc .lenders_national.csv.crc
hdfs dfs -getmerge hmda/lenders/lenders_state lenders_state.csv
hdfs dfs -getmerge hmda/lenders/lenders_national lenders_national.csv
```

On your laptop (Python 3; only step 6 needs `pip install pymongo`):

```bash
python analysis/fetch_state_trends.py   # -> results/analysis/q4_state_trend_api.csv
python analysis/make_charts.py          # -> results/analysis/charts.html

# 6. MongoDB. Needs the Census county file in data/ (not in git):
#    https://www2.census.gov/geo/docs/maps-data/data/gazetteer/2026_Gazetteer/2026_Gaz_counties_national.zip
#    and MONGODB_URI set to a MongoDB Atlas connection string
python db/load_mongo.py                 # drops and reloads the 4 collections
python db/check_mongo.py                # should print 94.7%, 16.9% and 93.9%
```

To run the website (step 7) you need Node.js 20 or newer. Details are in [`web/README.md`](web/README.md).

```bash
cd web
npm install
# create web/.env.local with one line: MONGODB_URI=<a MongoDB Atlas connection string>
npm run dev                             # open http://localhost:3000
```

**Tips for running on the cluster**
- Run long jobs with `nohup ... &` so they keep going if your browser tab closes.
- Add `--deploy-mode client` to `spark-submit`, otherwise your `print()` output doesn't show up in the log
  (you'd have to dig it out with `yarn logs -applicationId <id> -log_files stdout`).
- Spark's progress bars use `\r`, which makes logs messy. This cleans them up:
  `tr '\r' '\n' < log.txt | grep -v -e WARN -e INFO -e "\[Stage"`.
