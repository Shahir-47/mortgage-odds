# Mortgage Odds — Progress so far

*CS-GY 6513 Big Data · Shahir (ka4121), Atheer (asa8396), Kavish (kr3565) · updated 2026-12-11 (step 8)*

**Goal:** use HMDA 2024–2025 mortgage data to (1) find what drives approval, (2) train a model that
predicts approval, and (3) build a website that shows a user their chance of approval and which
lenders approve people like them.

**Status:** Steps 1–7 done. Step 8: report, slides and speaking script are drafted (Kavish has the files); left to do is the demo, practice and submission (see step 8 below).

```
 1. Download raw data      ✅ done   ingest/download_hmda.sh
 2. Clean + 1M sample      ✅ done   etl/clean_sample.py
 3. MapReduce counts       ✅ done   mapreduce/mapper.py, mapreduce/reducer.py
 4. Spark SQL analysis     ✅ done   analysis/analysis.py, analysis/fetch_state_trends.py, analysis/make_charts.py,
                                     analysis/lenders.py (Q3 lender lists for the website)
 5. MLlib model            ✅ done   model/train_model.py
 6. Load into MongoDB      ✅ done   db/load_mongo.py, db/check_mongo.py
 7. Next.js website        ✅ done   web/ (PR #6)
 8. Report + demo          🟡 ready  report, 5 slides and script drafted; demo in class the week of Dec 15
```

---

## Where everything lives

| What | Where |
|---|---|
| Cluster | NYU Dataproc, master node `nyu-dataproc-m` (log in with NYU NetID) |
| Data (raw + clean) | **HDFS** under `/user/kr3565_nyu_edu/hmda/` — never in GitHub (too big) |
| Code | This folder → goes into the team GitHub repo |
| Saved outputs for the report | `results/` |
| Q3 lender lists in HDFS | `/user/ka4121_nyu_edu/hmda/lenders/` (Shahir's HDFS home; CSV copies in `results/analysis/`) |
| Website data | **MongoDB Atlas**, free cluster `Cluster0`, database `mortgage_odds` (ask Shahir for access) |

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
- `analysis/fetch_state_trends.py` (laptop): 2021–2025 denial rate per state from the public HMDA Data Browser API,
  plus the nationwide rate (rows with state `US`) → `results/analysis/q4_state_trend_api.csv`.
- `analysis/make_charts.py` (laptop, no installs needed) → **`results/analysis/charts.html`** (14 interactive Plotly charts;
  open in a browser, camera icon saves a PNG for the report/slides).

| Question | Answer from the data |
|---|---|
| Q1 What affects approval? | Income <$50k: 59% approved vs ~94% at $150k+. DTI >60%: 12%. Loans <$150k: 63%. Loan ≥5x income: 62%. VA 92% vs conventional 84%. Lowest states MS 72%, LA 74%, KY 78%; lowest counties mostly rural Kentucky. |
| Q2 What matters most? | DTI. Above 60% DTI approval is <25% at every LTV; LTV matters mainly above 100%. Denial reasons: DTI 39%, **credit history 36%** (not in HMDA → limit of our model), cash 16%. |
| Q3 Which lenders approve people like me? | First version: `q3_lenders_by_segment.csv`, top 10 lenders per DTI × income group (50+ apps). The website uses the lists from `analysis/lenders.py` instead (below). Most big lenders approve 85–97%; manufactured-home lenders are far lower (21st Mortgage 29%, Vanderbilt 31%, Triad 45%). |
| Q4 Change since 2022? | National home-purchase denial rate 11.7% (2021) → 13.5% (2022) → 15.0% (2023) → 14.4% (2024) → 13.9% (2025), from the API's nationwide endpoint. Our own Spark numbers on raw data: 14.46% / 13.94%, a match. The first version added up the states, which left out the ~1% of applications with no state listed (about two thirds of them denied), so it was 0.3 to 0.6 pts too low. Some MO/KY counties rose 10–16 pts from 2024 to 2025. |

**Q3 lender lists for the website (`analysis/lenders.py`, cluster).** The first Q3 table listed a lender twice
when it changed names (Lennar), mixed manufactured-home lenders into everyone's lists, ranked builder-owned lenders
next to regular ones, and had no per-state lists. The new script fixes all four:

- **One row per lender:** grouped by LEI, with the name from the lender's latest year.
- **State lists:** state × DTI range × home type (site-built or manufactured), lenders with 20+ applications.
  **National lists:** DTI range × income band × home type, 50+ applications. The website uses the state list
  when it has 3+ lenders, otherwise the national one.
- **Ranking:** a smoothed approval rate, (approved + 20 × list rate) ÷ (apps + 20), so small lenders get pulled
  toward the list's rate. In a list where 90% get approved, 30 of 30 scores 96.0% and 970 of 1,000 scores 96.9%,
  so the bigger lender ranks first. Top 10 per list.
- **Builder-owned lenders** (15, by LEI: PulteGroup, NVR, Toll Brothers, KB Home, M/I Homes, D.R. Horton, Lennar,
  DSLD, Taylor Morrison, Mattamy, Century Communities, Dream Finders, Hovnanian, Ashton Woods, Clayton Homes'
  Vanderbilt) get their own top 10 in each list. They mostly lend on homes their builder sells, so they approve
  close to 100%.
- **Output:** `results/analysis/lenders_state.csv` (721 lists, 4,093 rows) and `lenders_national.csv` (84 lists,
  827 rows).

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

## Step 6: MongoDB ✅

`db/load_mongo.py` (laptop) loads everything the website needs into **MongoDB Atlas** (free cluster `Cluster0`,
database `mortgage_odds`). It drops and reloads the collections, so it's safe to run again.

| Collection | Documents | What's in it |
|---|---:|---|
| `model` | 1 | `lr_website.json`: intercept, 71 coefficients, reference levels, overall rate. `_id` is `"lr"`. |
| `counties` | 3,222 | Every county in the 2026 Census Gazetteer file, with its name, state and 2024 approval rate from `county_rate.csv`. 3,157 have their own rate; the rest use the overall rate, same as `train_model.py`. Indexed on `state_code` for the dropdowns. |
| `lenders_state` | 721 | One document per state × DTI range × home type, with its lenders inside. `_id` like `"NJ\|36-43%\|0"`. |
| `lenders_national` | 84 | One document per DTI range × income band × home type. `_id` like `"36-43%\|$75-100k\|0"`. |

- The loader drops lenders whose approval rate is below their list's average (TRIAD at 3.98% in a list where
  11.66% get approved), so a list never suggests a below-average lender. After that, 257 of the 376 site-built
  state lists still have 3+ lenders; the other 119 fall back to the national list.
- 3 codes in `county_rate.csv` have no Census name: Guam (66010) and the U.S. Virgin Islands (78010, 78030).
  The Census file leaves out the island areas, so the site can't list them.
- `db/check_mongo.py` runs the website's lookups in Python and checks the model math: Harris County TX at 40% DTI
  gives 94.7%, at 65% DTI 16.9%, Mercer County NJ (FHA, 46% DTI) 93.9%. Full example: a $300k loan at 6.5% for 30
  years is $1,896 a month; with $500 taxes and insurance and $1,000 other debts on a $100k income, DTI is 40.8%
  and the chance is 94.7%. The website's API should give the same numbers.

## Step 7: Website (Atheer) ✅

Built in `web/` (Next.js) and merged in PR #6. How to run it: `web/README.md`.

- **Checked on 2026-12-11** against the merged `main`: `npm run build` and lint pass, and the API gives the same
  numbers as `db/check_mongo.py`: Harris County TX at 40% DTI 94.7%, at 65% DTI 16.9%. Chittenden County VT
  (65% DTI) falls back to the national list (5 lenders), as planned.
- The model stored in MongoDB matches `results/model/lr_website.json` exactly (intercept and all 71 coefficients).
- The page shows the credit-score note the proposal promised, and the number of applications next to each lender.
- **For the report:** state lists only include lenders with 20+ applications (national lists 50+). A stricter
  50+ rule for state lists would push 80% of state lists to the national fallback instead of 61%, so we kept 20.

What the site needed to do (the plan we built it from):

- **The user enters:** state and county, yearly income, monthly debt payments (car, student loans, cards; not
  rent), loan amount, home price, interest rate, monthly property tax + insurance, loan type (conventional, FHA,
  VA, USDA) and whether it's a manufactured home. Loan length can default to 30 years.
- **The site shows:** their chance of approval from the step 5 model, the numbers behind it (monthly payment,
  DTI, LTV), and the lenders that approve people like them. That's the state list for their DTI range and home
  type, or the national list for their DTI range and income band when the state list has fewer than 3 lenders.
  Builder lenders go in their own section. The proposal also promised a note that the estimate doesn't include
  credit score and is based on applicants with similar finances.
- **The math:** `db/check_mongo.py` does all of it in Python: the DTI and LTV ranges, the monthly payment,
  DTI = (other debts + housing payment) ÷ monthly income, the model formula and the lender lookup. A correct site
  gives the same answers: Harris County TX at 40% DTI 94.7%, at 65% DTI 16.9%, Mercer County NJ (FHA, 46% DTI) 93.9%.
- **The data:** MongoDB Atlas, database `mortgage_odds`, with a read-only login from Shahir. The collections and
  document ids are in step 6.

## Step 8: Report + demo 🟡

The professor gives each team **20 minutes for the presentation, demo and questions**, so the deck is **5 slides**
(about 11 minutes including the demo, leaving ~8 for questions).

| File (Kavish's laptop, not in git) | What it is |
|---|---|
| `report/report.pdf` (+ `report.tex`, `figures/`) | 19-page LaTeX report covering every section in the professor's report guidelines |
| `presentation/Mortgage_Odds_5_slides.pptx` | the 5-slide deck; the speaking script is in each slide's speaker notes |
| `presentation/Presentation_Script.pdf` | who says what, timing, demo inputs and likely questions with answers |
| `presentation/Mortgage_Odds_15_slides_backup.pptx` | longer version, if we ever need more slides |

**Who presents:** Shahir slide 1 (+ Q3 lenders, MongoDB), Kavish slides 2–4, Atheer slide 5 (live demo).

**Still to do:**
- [ ] **Make the repo visible to the professor** (public, or add the professor/TAs as collaborators). The report and
      slides link to it. *(Shahir, repo owner)*
- [ ] Shahir and Atheer: check the "Team Contributions" table in the report.
- [ ] Pick the demo laptop, test the website on it the day before (needs Node.js and `web/.env.local`).
- [ ] Record a 1–2 minute backup video of the three demo examples.
- [ ] Practice once with a timer (aim for ~11 minutes).
- [ ] After the demo, one of us submits the report on Brightspace (and the code link, or a zip if the professor asks).

---

## What we've learned so far (early findings)

1. **About 86% of applications are approved, 14% denied.** A model that approves everyone is already 86% "accurate",
   so we must report precision/recall for **denials** (as the proposal says).
2. **Debt-to-income only hurts above 50%:** approval is ~90–92% from 20% to 49% DTI, 77% at 50–60%, and **12% above 60%**.
3. **Surprise:** DTI *under* 20% has lower approval (78.6%) than 20–49% — likely unusual/unverifiable income.
4. **Loan-to-value matters less:** 93% approval with 20%+ down (LTV ≤ 80%), 81% when LTV > 100%.
5. **Manufactured-home lenders** (2024: 21st Mortgage 29%, Vanderbilt 30%, Triad 44% approval; both years together: 29%, 31%, 45%) are among the biggest
   lenders and approve far fewer applicants — they serve a different market.

---

## Differences from the proposal (explain these in the report)

- **Sample size:** 1,000,680 rows (699,566 from 2024 to train, 301,114 from 2025 to test) instead of the proposal's
  "up to 3 million" (2M + 1M), to stay within the course's ~1M-row cap.
- **Filters:** besides the proposal's filters (approved or denied, home purchase, 1–4 units, owner-occupied), we
  also dropped second liens, business loans, reverse mortgages and home-equity lines (step 2 funnel).
- **Q4 by county:** only 2024 to 2025, because those are the only years we have full files for. The state and
  national trends cover 2021 to 2025 through the API.
- **Denial rates in the intro:** the proposal's "16% in 2021 to 25% in 2023" counts all mortgage applications.
  Our Q4 numbers are home purchases only (11.7% in 2021, 15.0% in 2023), so say which one a number refers to.

## Decisions we made (these were open before)

1. **Missing DTI / LTV rows.** Rows where these are missing have only ~47–52% approval, and website users always
   type values in. The model trains only on rows with DTI and LTV filled in (step 5). Mention it in the report.
2. **Manufactured homes.** Kept. The model has a `manufactured` input, the lender lists keep manufactured homes
   separate, and the form needs to ask "manufactured home? yes/no".
3. **Website inputs.** The model needs county, income, loan amount, home price (for LTV), loan type and
   manufactured yes/no. DTI comes from the user's other monthly debts plus the estimated mortgage payment
   (loan, interest rate, loan length, monthly taxes + insurance), the way `db/check_mongo.py` does it.
4. **How the website gets predictions.** The logistic regression formula is stored in MongoDB (`model`) and a
   Next.js API route computes the score. `db/check_mongo.py` has the same math in Python to test against.
5. **Lender ranking.** 20+ applications for a state list, 50+ for a national list, smoothed score, top 10, and
   lenders below the list's average approval are dropped.

## Who's doing what

| Who | Done / doing |
|---|---|
| Kavish | Steps 1–5: download, cleaning + sample, MapReduce, analysis + charts, model |
| Shahir | Q3 lender lists (`analysis/lenders.py`), step 6 MongoDB (`db/`), and the Q4 nationwide fix |
| Atheer | Step 7 website (`web/`): Next.js form and results page, connected to MongoDB; that part of the demo |
| Everyone | Report and slides (drafted by Kavish; review your parts), presentation and Q&A |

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
# Q3 lender lists -> hmda/lenders/ in your HDFS home, then one CSV each to copy into results/analysis/
cd ~/analysis && spark-submit --deploy-mode client lenders.py
rm -f lenders_state.csv lenders_national.csv .lenders_state.csv.crc .lenders_national.csv.crc
hdfs dfs -getmerge hmda/lenders/lenders_state lenders_state.csv
hdfs dfs -getmerge hmda/lenders/lenders_national lenders_national.csv
# step 6 runs on a laptop: see "Running it yourself" in the README
```

**Cluster tips**
- Run long jobs with `nohup ... &` so they survive a browser disconnect.
- On this cluster, `print()` output from Spark jobs does **not** appear in the nohup log. Read it with:
  `yarn logs -applicationId <application_id> -log_files stdout` (the id is in the log, `grep application_ ~/clean_log.txt`).
- `hdfs dfs -cat file | head` prints a harmless "Unable to write to output stream" — add `2>/dev/null`.
