# step 6, loads the website's data into MongoDB Atlas
# run from the repo folder on your laptop
#   pip install pymongo
#   export MONGODB_URI="mongodb+srv://..."     (Mac / Linux)
#   $env:MONGODB_URI="mongodb+srv://..."       (Windows PowerShell)
#   python3 db/load_mongo.py
#
# collections in the mortgage_odds database
#   model             the logistic regression formula from lr_website.json, 1 document
#   counties          1 document per county with its name, state and county_rate
#   lenders_state     1 document per state x DTI range x manufactured, lenders inside
#   lenders_national  1 document per DTI range x income band x manufactured, lenders inside
#
# every run drops and reloads these collections, so it's fine to run it again

import csv
import json
import os
import zipfile

from pymongo import MongoClient

DB_NAME = "mortgage_odds"
MODEL_FILE = "results/model/lr_website.json"
COUNTY_RATE_FILE = "results/model/county_rate.csv"
COUNTY_NAMES_ZIP = "data/2026_Gaz_counties_national.zip"
STATE_LISTS_FILE = "results/analysis/lenders_state.csv"
NATIONAL_LISTS_FILE = "results/analysis/lenders_national.csv"

client = MongoClient(os.environ["MONGODB_URI"])
db = client[DB_NAME]

# ---------------------------------------------------------------- model
with open(MODEL_FILE) as model_file:
    model = json.load(model_file)
model["_id"] = "lr"

db.model.drop()
db.model.insert_one(model)
print("model: 1 document with", len(model["coefficients"]), "coefficients")

# ---------------------------------------------------------------- counties
# county_rate.csv only has counties that had applications in the 2024 sample.
# The Census file has every county, so the website can list all of them.
rates = {}
with open(COUNTY_RATE_FILE, newline="") as rate_file:
    reader = csv.DictReader(rate_file)
    for row in reader:
        rates[row["county_code"]] = row

# The Census file is pipe-separated text inside the zip. Some names have
# accents (Doña Ana County), so try utf-8 first.
census_text = None
with zipfile.ZipFile(COUNTY_NAMES_ZIP) as zip_file:
    for file_name in zip_file.namelist():
        if file_name.endswith(".txt"):
            raw_bytes = zip_file.read(file_name)
            try:
                census_text = raw_bytes.decode("utf-8-sig")
            except UnicodeDecodeError:
                census_text = raw_bytes.decode("latin-1")

lines = census_text.splitlines()
header = lines[0].split("|")
for index in range(len(header)):
    header[index] = header[index].strip()
state_col = header.index("USPS")
code_col = header.index("GEOID")
name_col = header.index("NAME")

counties = []
matched = set()
for line in lines[1:]:
    if line.strip() == "":
        continue
    parts = line.split("|")
    code = parts[code_col].strip()

    county = {}
    county["_id"] = code
    county["state_code"] = parts[state_col].strip()
    county["name"] = parts[name_col].strip()
    if code in rates:
        county["county_rate"] = float(rates[code]["county_rate"])
        county["apps_2024"] = int(rates[code]["apps"])
        matched.add(code)
    else:
        # no 2024 applications in the sample, so the model uses the overall
        # rate, same as train_model.py does
        county["county_rate"] = model["overall_rate"]
        county["apps_2024"] = 0
    counties.append(county)

db.counties.drop()
db.counties.insert_many(counties)
db.counties.create_index("state_code")

unmatched = []
for code in rates:
    if code not in matched:
        unmatched.append(code)
unmatched.sort()
print("counties:", len(counties), "documents,", len(matched), "with their own rate")
print("codes in county_rate.csv with no Census name:", len(unmatched), unmatched[:20])

# ---------------------------------------------------------------- lender lists
# One document per segment with its lenders inside, so the website gets a
# whole list with one lookup by _id, for example "NJ|36-43%|0".


def by_rank(lender):
    return lender["rank"]


def load_lists(file_name, segment_cols):
    segments = {}
    with open(file_name, newline="") as list_file:
        reader = csv.DictReader(list_file)
        for row in reader:
            key_parts = []
            for col in segment_cols:
                key_parts.append(row[col])
            key = "|".join(key_parts)

            if key not in segments:
                segment = {}
                segment["_id"] = key
                for col in segment_cols:
                    segment[col] = row[col]
                segment["manufactured"] = int(row["manufactured"])
                segment["apps"] = int(row["segment_apps"])
                segment["approval_pct"] = float(row["segment_approval_pct"])
                segment["lenders"] = []
                segment["builder_lenders"] = []
                segments[key] = segment

            # a segment where no lender reached the minimum has one empty row
            if row["lei"] == "":
                continue

            lender = {}
            lender["rank"] = int(row["lender_rank"])
            lender["lei"] = row["lei"]
            lender["name"] = row["lender_name"]
            lender["apps"] = int(row["apps"])
            lender["approved"] = int(row["approved"])
            lender["approval_pct"] = float(row["approval_pct"])

            # only keep lenders that approve at least as often as the segment
            # overall. otherwise a list can be all bad options, like TRIAD at
            # 3.98% in a segment where 11.66% get approved. these lenders always
            # rank last in their list, so dropping them leaves no gaps in rank
            if lender["approval_pct"] < segments[key]["approval_pct"]:
                continue

            if row["builder"] == "":
                segments[key]["lenders"].append(lender)
            else:
                lender["builder"] = row["builder"]
                segments[key]["builder_lenders"].append(lender)

    docs = []
    for key in segments:
        segment = segments[key]
        segment["lenders"].sort(key=by_rank)
        segment["builder_lenders"].sort(key=by_rank)
        docs.append(segment)
    return docs


state_docs = load_lists(STATE_LISTS_FILE, ["state_code", "dti_bucket", "manufactured"])
db.lenders_state.drop()
db.lenders_state.insert_many(state_docs)
print("lenders_state:", len(state_docs), "documents")

national_docs = load_lists(NATIONAL_LISTS_FILE, ["dti_bucket", "income_band", "manufactured"])
db.lenders_national.drop()
db.lenders_national.insert_many(national_docs)
print("lenders_national:", len(national_docs), "documents")

print("done, collections in " + DB_NAME + ":", sorted(db.list_collection_names()))
