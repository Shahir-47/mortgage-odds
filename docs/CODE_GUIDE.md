# Code Guide: every file, explained in plain English

This guide walks through the project code **from top to bottom**, in the order the pipeline runs.
Read it next to the code: each section says which lines it covers. Part 1 explains the big ideas
you need first. Part 3 lists questions a professor is likely to ask, with answers.

---

## Part 1: Big ideas (read this first)

| Idea | Plain-English meaning |
|---|---|
| **HMDA** | A U.S. law that makes lenders report every mortgage application. The government publishes them (without names). One row = one application. |
| **LAR** | "Loan Application Register" = the big file of applications (12–13 million rows per year). |
| **TS** | "Transmittal Sheet" = a small file with one row per lender, which gives us the lender's **name**. |
| **LEI** | A lender's ID code. It is how we join applications (LAR) to lender names (TS). |
| **Cluster** | Many computers working together. Ours is NYU Dataproc. You type commands on the "master" node (`nyu-dataproc-m`). |
| **HDFS** | The cluster's shared disk. Big files are split into blocks and spread over many machines. `hdfs dfs -ls`, `-put`, `-cat` work like normal `ls`, copy, `cat`. |
| **Spark / PySpark** | A tool that runs one program across the whole cluster. You write Python; Spark splits the data and work across machines. |
| **DataFrame** | A table in Spark (rows and named columns), like a spreadsheet or SQL table, but spread over many machines. |
| **Lazy evaluation** | Spark does **not** run a step when you write it. It only records the plan. The work happens when you ask for a result (`.show()`, `.count()`, `.collect()`, `.write`). That's why a script can look like it does nothing and then suddenly take 10 minutes at a `.count()`. |
| **`.cache()`** | "Keep this table in memory, because I'll use it again." Saves re-reading it from disk. |
| **Parquet** | A compressed column-based file format. Much smaller and faster than CSV for Spark. |
| **MapReduce** | The original Hadoop way to process big data. **Map**: read each line and emit `key → value`. Hadoop **sorts** everything by key. **Reduce**: add up the values for each key. |
| **Spark SQL** | Writing normal SQL (`SELECT ... GROUP BY ...`) against Spark tables. |
| **MLlib** | Spark's machine-learning library. |
| **Label** | The answer the model learns to predict. Ours is `approved` (1 = approved, 0 = denied). |
| **Feature** | An input the model uses to predict, such as income or loan amount. |
| **Train / test** | The model learns from **training** data (2024) and is graded on **test** data it has never seen (2025). |

**HMDA codes we use a lot**

| Column | Values |
|---|---|
| `action_taken` | 1 = loan made, 2 = approved but buyer walked away, 3 = denied (4–8 = withdrawn, incomplete, etc. → dropped) |
| `loan_purpose` | 1 = buying a home |
| `occupancy_type` | 1 = buyer will live there |
| `lien_status` | 1 = first mortgage |
| `loan_type` | 1 = conventional, 2 = FHA, 3 = VA, 4 = USDA |
| `construction_method` | 1 = site-built, 2 = manufactured home |
| `debt_to_income_ratio` | text ranges such as `<20%`, `20%-<30%`, exact `36`…`49`, `50%-60%`, `>60%`, `NA`, `Exempt` |
| `income` | in **thousands** of dollars (`85` = $85,000) |

---

## Part 2: The files, in pipeline order

```
Step 1  ingest/download_hmda.sh        internet -> HDFS
Step 2  etl/clean_sample.py            HDFS raw -> clean 1M sample (Parquet + TSV)
Step 3  mapreduce/mapper.py + reducer.py   TSV -> counts per county and per lender
Step 4  analysis/analysis.py           Spark SQL -> 13 result tables
        analysis/fetch_state_trends.py public API -> 2021-2025 state trends
        analysis/make_charts.py        tables -> charts.html
Step 5  model/train_model.py           sample -> 2 trained models + scores + website formula
```

---

### Step 1: `ingest/download_hmda.sh` (Bash)

**Job:** download the official HMDA zip files and put the CSVs into HDFS.

| Lines | What happens |
|---|---|
| 15 | `set -euo pipefail` = "stop the script at the first error", so it never carries on half-broken. |
| 17–21 | Settings: which years, the download website, a temporary folder, where in HDFS to save. `${YEARS:-2024 2025}` means "use `$YEARS` if set, otherwise `2024 2025`". |
| 27–53 | `load_file` function, run once per year per file type (`lar` or `ts`): |
| 34–37 | If the file is already in HDFS, skip it. This makes the script safe to re-run. |
| 41 | `curl` downloads the zip. `--retry 5` retries on network errors; `-C -` resumes a half-finished download. |
| 44–45 | `unzip -t` checks the zip isn't corrupted; `unzip -l` lists what's inside. |
| 50 | **The key trick.** `unzip -p` streams the unzipped CSV into `hdfs dfs -put -` (the `-` means "read from the pipe"). The 9 GB of CSV never touches the small local disk; it goes straight into HDFS. `-x "__MACOSX/*"` skips a hidden Mac junk file that was in the 2025 zip. |
| 52 | Deletes the zip afterwards to save space. |
| 55–58 | Loop: for each year, load the lender file, then the application file. |
| 60–78 | Checks: prints file sizes, the first 2 lines of each file, and row counts (`wc -l` minus 1 for the header). |

**Result:** `hmda/raw/lar/year=2024/lar_2024.csv` (12.2M rows), the 2025 file (13.5M), and two small TS files.

---

### Step 2: `etl/clean_sample.py` (PySpark)

**Job:** keep only the applications our project is about, clean messy columns, add lender names,
and take a fair 1-million-row sample.

| Lines | What happens |
|---|---|
| 14–26 | Imports, file paths, sample sizes (`700,000` from 2024, `300,000` from 2025), and `SEED = 42` so the random sample is the same every run. Starts Spark. |
| 33–35 | `num(c)` turns text into a number **only if it looks like a number** (a regular expression check). `NA`, `Exempt` and blanks become `null` (empty) instead of crashing. |
| 41–43 | **Read the raw CSVs.** Everything is read as text (`inferSchema=False`) because columns mix numbers and words. `quote` and `escape` handle lender names containing commas. The folder name `year=2024` becomes a column automatically; we replace it with the real `activity_year`. |
| 47–56 | **The 8 filters**, as a list of (name, condition). Approved/denied only, home purchase, owner-occupied, 1–4 units, first mortgage, not business, not reverse mortgage, not a home-equity line. |
| 58–71 | **The funnel.** For each filter, count how many rows survive it *and all filters before it* (`cum = cum & cond`), all in **one pass** over 25M rows. Prints the table you saw (12.2M → 3.6M). `F.coalesce(cond, False)` treats a missing value as "fails the filter". |
| 73–76 | Apply all filters together → `filtered`. |
| 79–94 | **Debt-to-income (DTI).** HMDA mixes ranges (`20%-<30%`) and exact numbers (`36`…`49`). `dti_num` turns each into one number (a range becomes its middle). `dti_bucket` groups everything into 7 clean ranges plus `Exempt` / `Missing`. |
| 96–103 | **Loan-to-value (LTV)** = loan ÷ home price, i.e. how small the down payment is. Turned into a number and grouped into 5 ranges. |
| 105–106 | Income (in thousands) and loan amount as numbers. |
| 108–138 | **Pick the columns to keep.** `approved` = 1 if `action_taken` is 1 or 2, else 0. `loan_to_income` = loan ÷ (income × 1000). The bottom group (denial reasons, race, sex, age) is kept **only for analysis, never as model inputs**: denial reasons are written *after* the decision (that would be cheating), and race/sex/age are protected characteristics. |
| 141–145 | **Lender names.** Reads the small TS file and joins it on `year + lei`. `F.broadcast` sends the small table to every machine, so the big table doesn't have to be shuffled. That makes the join fast. |
| 148–153 | Builds a "stratum" label like `2024_CA_1` (year, state, approved?). `persist` keeps the table in memory because it's used several times. |
| 156–169 | **Stratified sampling.** For each year, fraction = target ÷ total (e.g. 700,000 ÷ 3,595,903 ≈ 0.195). `sampleBy` takes that same fraction from **every** stratum, so each state and the approve/deny mix keep their real proportions. |
| 171–174 | Save as **Parquet**, split into folders by `year` and `state_code` (faster to read one year or one state later). |
| 177–207 | **Checks**: sample approval rate vs full data (85.67% vs 85.64%, so the sample is fair), approval by DTI and LTV range, how many values are missing, first 5 rows. |
| 210–215 | Saves a **6-column tab-separated text copy** (`year, state, county, lei, lender_name, approved`) for the MapReduce step, which reads plain text. Tabs and newlines inside lender names are replaced so they don't break the format. |

---

### Step 3: `mapreduce/mapper.py` and `mapreduce/reducer.py` (Hadoop streaming)

**Job:** count applications and approvals per county and per lender, the classic MapReduce way.

Hadoop "streaming" lets us write the mapper and reducer as normal Python programs that read lines
from standard input and print lines.

**`mapper.py`.** Runs on every line of the TSV, on many machines at once.
- Splits the line on tabs into the 6 fields, skips broken lines.
- Prints **two** key/value lines per application:
  - `county|2024|06037  1  1` → "one application in this county, and it was approved (1)"
  - `lender|2024|<lei>|<name>  1  1` → the same for the lender.
- `|` separates parts of the key, so a `|` inside a lender name is replaced with `/`.

**Between map and reduce, Hadoop sorts all lines by key**, so every line for the same key arrives together.

**`reducer.py`.**
| Lines | What happens |
|---|---|
| 12 | Start with no current key and zero counts. |
| 14–22 | Read each line `key \t apps \t approved`, skipping bad lines. |
| 23–26 | When the key changes, the previous key is finished: print its totals and reset. |
| 27–28 | Add this line's numbers to the running totals. |
| 30–31 | Print the very last key. |

**Combiner:** the reducer's output has the same format as its input, so Hadoop also runs it on each
mapper's output *before* sending it over the network (a "mini-reduce"). That sends far less data.

**Result:** 7,951 lender-year rows and 6,298 county-year rows. Totals match the sample exactly.

The run command (in the README) is:
`hadoop jar hadoop-streaming.jar -files mapper.py,reducer.py -mapper ... -combiner ... -reducer ... -input ... -output ...`

---

### Step 4a: `analysis/analysis.py` (Spark SQL)

**Job:** answer the 4 research questions as tables. Each table is printed and saved as one CSV.

| Lines | What happens |
|---|---|
| 24–30 | `save(name, sql)`: run a SQL query, print its first rows, write it as **one** CSV (`coalesce(1)` = merge into one file). |
| 34 | Registers the sample as a SQL table named `s`. |
| 37–68 | Makes table `a` = `s` plus readable groups: income bands, loan-size bands, loan-to-income bands, ordered DTI/LTV labels, loan type names. The `1:`, `2:`… prefixes only make the bands sort in the right order. |
| 71–79 | Reads the MapReduce output and splits each key on `|` into kind / year / code / lender name → table `mr`. |
| 81 | `RATE` is reused in every query: number of applications, number approved, approval %. |
| 85–88 | **Q1**: one loop makes 5 tables: approval % by income, loan amount, loan-to-income, DTI and loan type. |
| 90–102 | **Q1**: approval by state (sample) and by county (from the **MapReduce** output; counties with 30+ applications). |
| 106–110 | **Q2**: DTI × LTV grid. Approval % for every combination (7 × 5 = 35 cells). |
| 112–124 | **Q2**: denial reasons. For each of the 9 reason codes, count denials that list it in any of the 4 reason columns. `UNION ALL` stacks the 9 one-row results. |
| 129–140 | **Q3**: lenders per segment. Groups by DTI range × income band × lender (50+ applications), then `ROW_NUMBER() OVER (PARTITION BY ...)` ranks lenders **within each segment** by approval rate. Keeps the top 10. |
| 143–149 | **Q3**: overall lender approval from the MapReduce counts (500+ applications). |
| 155–161 | **Q4**: reads the **full raw** data again (not the sample), keeps home-purchase decisions, flags denials → table `hp`. |
| 163–166 | Denial % per year from our raw data, to cross-check the government API. |
| 168–181 | Denial % per county in 2024 and 2025 (200+ decisions in both years), joined side by side, with the change in points. |

### Step 4b: `analysis/fetch_state_trends.py` (plain Python, runs on the laptop)

**Job:** get 2021–2025 data we don't have files for, using the public HMDA Data Browser API.

- Line 33: builds a web address such as `...aggregations?states=NY&years=2023&actions_taken=1,2,3&loan_purposes=1`.
  The API allows only 2 filters, and it would add several states together, so we ask once per state.
- Lines 32–46: `fetch` downloads it, un-gzips it if needed, reads the JSON, and retries up to 4 times on errors.
- Lines 49–62: for every year × state, approved = codes 1 + 2, denied = code 3, denial rate = denied ÷ decided.
  Prints the national rate per year and waits 0.15 seconds between calls to be polite to the API.
- Lines 64–68: writes `results/analysis/q4_state_trend_api.csv` (260 rows = 5 years × 52).

### Step 4c: `analysis/make_charts.py` (plain Python, runs on the laptop)

**Job:** turn the CSVs into one interactive web page, `charts.html`.

- Lines 26–44: helpers. `load` reads a CSV (skips it if missing), `label` removes the `1:` sort prefix,
  and `fnum` converts text to a number.
- Lines 50–76: `base_layout` sets shared chart styling; `bar_chart` makes one bar chart from a band table.
- Lines 79–230: one block per chart. Each adds (question, title, caption, chart data, layout) to the
  `charts` list. The chart types are bars, a state map, a county map (using a county-shapes file), a heatmap,
  a horizontal bar chart, a scatter plot, a line chart and change maps.
- Lines 233–279: writes the HTML page. Each chart is a `<div>`, and the page loads **Plotly.js** (a charting
  library that runs in the browser) and draws each chart with `Plotly.newPlot(...)`.

No packages need to be installed: Python only writes text; the browser does the drawing.

---

### Step 5: `model/train_model.py` (Spark MLlib)

**Job:** learn from 2024 applications to predict approval, test on 2025, and export a formula for the website.

**Section 1: rows the model can use (lines 48–71)**
- Drops rows with missing/exempt DTI or LTV, or missing income (about 14% of rows). A website user always
  types these in, so the model shouldn't learn from rows where they're blank. Those rows behave very
  differently (about 50% approval).
- Makes the model inputs:
  - `log_income`, `log_loan`: the **logarithm** of income and loan amount. The log squashes big numbers, so going
    from $50k → $100k counts about the same as $100k → $200k. Models handle that better.
  - `loan_to_income`, capped at 10 so a few extreme values don't dominate.
  - `manufactured`: 1 if `construction_method` is 2.
- Splits into `train0` (2024) and `test0` (2025).

**Section 2: county approval rate (lines 73–88)**
- A county has ~3,000 possible values, which is too many to give each its own input. Instead, each county gets
  **one number: its 2024 approval rate.**
- **Smoothing** (`COUNTY_SMOOTHING = 50`): `(approved + 50 × overall_rate) ÷ (apps + 50)`. A county with only
  3 applications gets pulled toward the national average instead of showing a fake 0% or 100%.
- Uses **2024 only**, so no information from the test year leaks into training.
- Counties not seen in 2024 get the overall rate (`fillna`).

**Section 3: one-hot encoding (lines 90–116)**
- Models need numbers, but DTI range, LTV range, loan type and state are categories.
  **One-hot** makes one 0/1 column per category value, e.g. `dti_bucket=>60%` is 1 for those applicants, else 0.
- The most common value (DTI `36-43%`, LTV `<=80%`, conventional, Texas) is the **reference**: it gets no
  column, and every coefficient means "compared with the reference".
- `VectorAssembler` packs all 71 inputs into one `features` column, which is the format MLlib expects.

**Section 4: train and score (lines 118–188)**
- **Logistic regression** (line 119): learns one weight per input. Score = intercept + Σ(weight × input),
  then the sigmoid `1 / (1 + e^-score)` turns it into a probability between 0 and 1.
  `regParam=0.001` is a small penalty that stops weights from growing huge on rare inputs.
- **Random forest** (line 121): 100 decision trees, each up to 10 questions deep, each trained on a random
  80% of rows. The forest averages the trees' votes. It can learn combinations like "high DTI **and**
  manufactured home" that a single formula can't.
- `scored` (127): adds `p_approve` and `p_deny = 1 − p_approve`. We treat **denial as the thing to catch**.
- `threshold_stats` (137): for a cutoff `t`, predict "denied" when `p_deny ≥ t`, then count:
  - **precision** = of the people we flagged, how many really were denied
  - **recall** = of the people really denied, how many we flagged
  - **F1** = a balance of the two
  - accuracy
- Lines 151–176: for each model, try cutoffs 0.05…0.95 **on 2024**, pick the best F1, then apply that
  same cutoff to 2025 (choosing it on the test data would be cheating). Also:
  - **AUC**: how well the model ranks denied applicants above approved ones (0.5 = random, 1 = perfect)
  - **PR-AUC**: the same idea, focused on the rare denials
  - **calibration**: group applicants by predicted % (0–10%, 10–20%…) and compare with what really happened
  - **by race**: actual vs predicted approval per group. Race is *not* an input; this only checks fairness.
- Lines 178–184: **baselines** to beat: "approve everyone" and "deny if DTI > 60%".

**Section 5: what the models learned (lines 190–197)**
- Logistic-regression weights, largest first. `odds_multiplier = e^weight`. For example, DTI > 60% has 0.011,
  so those applicants' odds of approval are about 1% of the reference group's.
- Random-forest **feature importance**: how much each input helped the trees' splits (adds up to 1).

**Section 6: the website formula (lines 199–216)**
- Saves a JSON file with the intercept, every weight, the reference levels and how to compute each input.
  The website can then compute the probability itself without running Spark.

**Results (2025 test):** random forest AUC 0.80, logistic regression 0.77. Logistic regression's
percentages match reality better (calibration), so the website uses it. Full numbers: `results/step5_model_output.txt`.

---

## Part 3: Questions you may be asked

**Why sample 1M rows instead of using all 25.8M?**
The professor capped the project at about 1M rows. We stratified by year × state × outcome, and the sample's approval
rate matches the full data within 0.05 points, so it is representative.

**Why train on 2024 and test on 2025, not a random split?**
It mimics real use: predicting next year's applications from last year's. It's a harder, more honest test.

**Why not use the interest rate, denial reasons or lender as inputs?**
That would be **leakage**: interest rate and costs exist only for approved loans, and denial reasons are written after a
denial. The model would look great but be useless for a new applicant. The lender is left out because the website
recommends lenders; it shouldn't be an input.

**Why not use race, sex or age?**
They are protected characteristics, and lending decisions must not depend on them. We keep them only to check whether the
model's errors differ by group.

**Why is accuracy not a good measure here?**
About 91% of 2025 test applications were approved, so "approve everyone" is 91% accurate and useless. We report AUC,
precision and recall for **denials**.

**What does MapReduce do that Spark doesn't?**
Spark could do the same counts. We used MapReduce to show the classic Hadoop model (map → sort/shuffle → reduce, with a
combiner) on the same data, and the totals matched the Spark sample exactly.

**Why can't the model do better than AUC 0.80?**
About a third of denials cite **credit history**, and public HMDA data has no credit scores. That's a limit of the data,
not of the code.

**What is a broadcast join?**
When one table is tiny (lender names, ~5,000 rows), Spark copies it to every machine, so the huge table can be joined in
place without moving it across the network.

**What is the combiner?**
A "mini-reducer" that runs on each mapper's machine before data is sent to the reducers. It works here because adding
counts can be done in any order and in pieces.
