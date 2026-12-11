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
        analysis/lenders.py            sample -> lender lists per state and DTI range (Q3, for the website)
Step 5  model/train_model.py           sample -> 2 trained models + scores + website formula
Step 6  db/load_mongo.py               model + counties + lender lists -> MongoDB Atlas
        db/check_mongo.py              runs the website's lookups against MongoDB
Step 7  web/app/page.tsx               the form the visitor fills in + the results
        web/app/api/counties/route.ts  MongoDB -> state and county dropdowns
        web/app/api/estimate/route.ts  MongoDB -> approval chance + lender list
        web/app/approval.ts            the model formula (same math as train_model.py)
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

- Lines 39–42: builds a web address such as `...aggregations?states=NY&years=2023&actions_taken=1,2,3&loan_purposes=1`.
  The API allows only 2 filters, and it would add several states together, so we ask once per state. For the
  national number (`US`) it asks the **nationwide** endpoint instead. Adding up the states leaves out
  applications with no state listed (about 1% of them, two thirds denied), which made our first national line
  0.3 to 0.6 points too low.
- Lines 38–55: `fetch` downloads it, un-gzips it if needed, reads the JSON, and retries up to 4 times on errors.
- Lines 58–70: for every year × state, plus `US`: approved = codes 1 + 2, denied = code 3, denial rate =
  denied ÷ decided. Prints the national rate per year and waits 0.15 seconds between calls to be polite to the API.
- Lines 72–76: writes `results/analysis/q4_state_trend_api.csv` (265 rows = 5 years × the 50 states, DC,
  Puerto Rico and `US`).

### Step 4c: `analysis/make_charts.py` (plain Python, runs on the laptop)

**Job:** turn the CSVs into one interactive web page, `charts.html`.

- Lines 26–44: helpers. `load` reads a CSV (skips it if missing), `label` removes the `1:` sort prefix,
  and `fnum` converts text to a number.
- Lines 50–76: `base_layout` sets shared chart styling; `bar_chart` makes one bar chart from a band table.
- Lines 79–236: one block per chart. Each adds (question, title, caption, chart data, layout) to the
  `charts` list. The chart types are bars, a state map, a county map (using a county-shapes file), a heatmap,
  a horizontal bar chart, a scatter plot, a line chart and change maps. The Q4 national line uses the `US` rows.
- Lines 239–285: writes the HTML page. Each chart is a `<div>`, and the page loads **Plotly.js** (a charting
  library that runs in the browser) and draws each chart with `Plotly.newPlot(...)`.

No packages need to be installed: Python only writes text; the browser does the drawing.

### Step 4d: `analysis/lenders.py` (Spark SQL)

**Job:** make the lender lists the website shows. It replaces the Q3 table in `analysis.py`, which listed Lennar
twice (it changed its name between years), put manufactured-home lenders in everyone's lists, ranked
builder-owned lenders next to regular ones, and had no per-state lists.

| Lines | What happens |
|---|---|
| 21–32 | Settings: reads the sample from Kavish's HDFS folder and writes to `hmda/lenders` in your own HDFS home. A lender needs 20+ applications to be in a state list and 50+ for a national list. `SMOOTHING = 20` is for the score (below), and `TOP = 10` lenders are kept per list. |
| 44–65 | The 15 **builder-owned lenders**, by LEI (PulteGroup, Lennar, D.R. Horton, Clayton Homes' Vanderbilt…). They mostly lend on homes their builder sells, so they approve close to 100%. They get their own ranking so they don't crowd out regular lenders. |
| 67–74 | One name per lender: `max_by(lender_name, year)` takes the name from its latest year. Everything after this groups by `lei`, so a renamed lender is one row. |
| 76–91 | `apps`: every application with a known DTI range, plus `manufactured` (1 if `construction_method` is 2) and an income band. |
| 93–135 | `LISTS_SQL`, one query used twice. `segments` = applications and approval rate per list. `lenders` = each lender in each list, with the minimum. `scored` adds the name, the builder flag and the **score**. `ranked` numbers the lenders 1, 2, 3… inside each list, separately for builders (`PARTITION BY {seg}, builder IS NOT NULL`). The last `SELECT` keeps the top 10 and still gives every list a row, so a list where no lender reached the minimum keeps its approval rate. |
| 137–149 | Runs the query for **state lists** (state × DTI range × home type) and **national lists** (DTI range × income band × home type). |
| 152–163 | Saves each as one CSV. `escape='"'` writes quotes inside names the way Python's `csv` module reads them. |
| 166–243 | Printed checks: rows and lists, no lender twice in a list (should be 0), how many states have 3+ lenders per DTI range, the NJ example, the old TRIAD case, Lennar, and which builder lenders were found. |

**The score** is a smoothed approval rate: (approved + 20 × list rate) ÷ (apps + 20). Small lenders get pulled
toward the list's rate. In a list where 90% get approved, 30 of 30 scores 96.0% and 970 of 1,000 scores 96.9%,
so the lender with the longer record ranks first.

**Result:** `lenders_state.csv` (721 lists, 4,093 rows) and `lenders_national.csv` (84 lists, 827 rows), copied
into `results/analysis/` with `hdfs dfs -getmerge`.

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

### Step 6: `db/load_mongo.py` (pymongo, runs on the laptop)

**Job:** put everything the website needs into MongoDB Atlas, so the site can answer a visitor with a few small
lookups instead of running Spark.

| Lines | What happens |
|---|---|
| 23–31 | File paths, and connecting with the `MONGODB_URI` environment variable (the Atlas connection string, which never goes in the code). |
| 33–40 | **`model`**: `lr_website.json` from step 5, stored as one document with `_id` `"lr"`. |
| 42–104 | **`counties`**: reads `county_rate.csv` and the Census county file (pipe-separated text inside a zip; it tries UTF-8 first because of names like Doña Ana County). Every Census county gets a document with its name and state. Counties with no 2024 applications in the sample get the overall rate, the same as `train_model.py`. The index on `state_code` makes the "counties in this state" dropdown fast. It prints the codes with no Census name: Guam and the U.S. Virgin Islands, which the Census file leaves out. |
| 111–168 | `load_lists` turns a lender CSV into **one document per list**, with an `_id` like `"NJ\|36-43%\|0"` (state, DTI range, manufactured) and the lenders inside, regular and builder lenders in separate arrays. The website gets a whole list with one lookup. Lines 149–154 drop lenders whose approval rate is below their list's average, so a list never suggests a below-average lender. |
| 171–181 | Loads **`lenders_state`** (721 documents) and **`lenders_national`** (84), then prints the collections. Every run drops and reloads them, so it's safe to run again. |

### Step 6: `db/check_mongo.py` (pymongo, runs on the laptop)

**Job:** run the same lookups and math the website will, in Python, to prove the data in MongoDB is right.

| Lines | What happens |
|---|---|
| 16–21 | Counts the documents in each collection and loads the model. |
| 24–66 | The same DTI, LTV and income ranges as `clean_sample.py` and `lenders.py`. |
| 69–81 | `monthly_payment` is the standard fixed-rate loan formula. `debt_to_income` = (other debts + housing payment) ÷ monthly income. HMDA's DTI includes the new mortgage, so the website has to add it. |
| 84–106 | `chance_of_approval` builds the same 71 inputs as `train_model.py` (log income, log loan, loan-to-income, manufactured, county rate, and the one-hot DTI, LTV, loan type and state) and applies `1 / (1 + e^-score)`. |
| 109–117 | `lender_list`: the state list if it has 3+ lenders, otherwise the national list for that DTI range and income band. |
| 137–161 | Test cases: Harris County TX at 40% DTI 94.7%, at 65% DTI 16.9%, Mercer County NJ (FHA, 46% DTI) 93.9%; a full example from payment to DTI to chance; and three lender lists (New Jersey, Vermont falling back to the national list, a Texas manufactured home). |

The website's API should do the same thing and give the same three numbers.

---

### Step 7: the website, `web/` (Next.js + TypeScript)

**Job:** a page where someone types in their finances and sees their chance of approval and lenders to try.
Next.js lets one project hold both the page (runs in the visitor's browser) and small **API routes** (run on the
server). Only the server talks to MongoDB, so the database password never reaches the browser.

**How a request flows:**
1. The page loads and asks `/api/counties` for the list of states, then for the counties in the chosen state.
2. The visitor fills in the form and presses **Estimate approval**.
3. The page works out the monthly payment, DTI and LTV itself, then sends them to `/api/estimate`.
4. The API looks up the model and the county in MongoDB, computes the chance, picks a lender list, and sends it back.

**`web/app/page.tsx`** (the page the visitor sees)

| Lines | What happens |
|---|---|
| 10–18 | The number boxes on the form: income, monthly debts, loan, home price, interest rate, taxes + insurance, loan length (default 30 years). |
| 36–43 | `useState` holds what's on screen: the status line, lender results, chosen state, and the state and county lists. |
| 45–65 | When the page opens, it asks `/api/counties` for every state in the database. |
| 67–89 | Whenever the state changes, it asks `/api/counties?state=TX` (for example) for that state's counties. |
| 106–131 | On submit: the standard mortgage payment formula, then **DTI = (other debts + loan payment + taxes/insurance) ÷ monthly income** and **LTV = loan ÷ home price**. HMDA's DTI includes the new mortgage, which is why the payment is added. |
| 145–175 | Sends county, income, loan, DTI, LTV, loan type and manufactured yes/no to `/api/estimate` and shows the answer. |
| 178–262 | The form itself: state and county dropdowns, the number boxes, loan type, manufactured-home checkbox, button. |
| 264–311 | The results: the credit-score note from the proposal, "State comparison" or "National comparison", the ranked lenders with approval rate and number of applications, and builder-affiliated lenders in their own list. |

**`web/app/api/counties/route.ts`**

| Lines | What happens |
|---|---|
| 7–10 | Connects to MongoDB using `MONGODB_URI` from `web/.env.local` (never in git). |
| 12–18 | Checks the state is two capital letters, so nothing strange gets sent to the database. |
| 31–35 | No state given: returns every distinct `state_code` in `counties` (for the state dropdown). |
| 37–43 | State given: returns that state's counties sorted by name, as `{code, name}`. |

**`web/app/api/estimate/route.ts`**

| Lines | What happens |
|---|---|
| 50–70 | Checks the input: a 5-digit county code, positive income and loan, a real DTI and LTV, loan type 1–4. Anything else gets a 400 error. |
| 76–91 | Loads the model (`_id: "lr"`) and the county from MongoDB at the same time. Unknown county gives a 404. |
| 93–103 | Calls `estimateApproval` (below) with the county's 2024 approval rate and its state. |
| 105–121 | Lender list: first the state list for this DTI range and home type (`"TX\|36-43%\|0"`). If it has fewer than 3 lenders, the national list for this DTI range and income band (`"36-43%\|$75-100k\|0"`). Same rule as `db/check_mongo.py`. |
| 123–128 | Sends back the chance, which list was used, and the lenders. |

**`web/app/approval.ts`** (the model formula)

| Lines | What happens |
|---|---|
| 21–31 | `getDtiBucket`: turns a DTI like 40.8 into `"36-43%"`, the same ranges as `clean_sample.py`. |
| 33–40 | `getLtvBucket`: same for LTV (`"<=80%"`, `"80-90%"`, ...). |
| 42–67 | `estimateApproval`: builds the same inputs as `train_model.py` (log income, log loan, loan-to-income capped at 10, manufactured, county rate, and a 1 for the visitor's DTI range, LTV range, loan type and state), adds up intercept + coefficient × input, and turns the score into a percentage with `100 / (1 + e^-score)`. A missing coefficient counts as 0, which is exactly what the reference levels (TX, 36–43%, ≤80%, conventional) mean. |

The other files in `web/` (`layout.tsx`, `globals.css`, `package.json`, config files, `public/`) are the
standard Next.js setup and styling.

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

**Why MongoDB for the website?**
Each visitor needs a few small lookups: one county, one lender list and the model formula. Each list is stored as one
document with its lenders inside, so the site gets a whole list in one lookup by `_id`. Spark and HDFS only run on the
cluster, so the website can't use them directly.

**How are lenders ranked, and why not just by approval rate?**
On raw rate, a lender with 30 of 30 approved beats one with 970 of 1,000, but 30 applications isn't much evidence. The
score pulls small lenders toward their list's average: (approved + 20 × list rate) ÷ (apps + 20). Lenders need 20+
applications for a state list and 50+ for a national one, and the loader drops any lender below its list's average.

**Why are builder lenders listed separately?**
Lenders owned by home builders (Lennar, D.R. Horton, Pulte…) mostly lend to people buying that builder's homes, so they
approve almost everyone. Ranked with regular lenders, they would push the lenders most buyers can actually use off the list.

**Why did the first Q4 line differ from our Spark numbers?**
It added up one API call per state, which left out applications with no state listed (about 1% each year, about two
thirds of them denied), so it came out 0.3 to 0.6 points low. The script now asks the API's nationwide endpoint, and
it matches Spark: 14.45% vs 14.46% for 2024, 13.94% vs 13.94% for 2025.
