# Step 6 check: run the website's lookups against MongoDB and verify the model math.
#
# Usage (after load_mongo.py, with MONGODB_URI set):
#   python3 db/check_mongo.py
#
# This is a Python version of the website's logic (web/app/approval.ts and
# web/app/api/estimate/route.ts). Both give the same results for the test cases below.

import math
import os

from pymongo import MongoClient

client = MongoClient(os.environ["MONGODB_URI"])
db = client["mortgage_odds"]

print("documents per collection")
for name in ["model", "counties", "lenders_state", "lenders_national"]:
    print("  " + name + ":", db[name].count_documents({}))

model = db.model.find_one({"_id": "lr"})
coefficients = model["coefficients"]


# Same DTI and LTV ranges as etl/clean_sample.py, so the inputs match the training data.
def dti_bucket(dti):
    if dti < 20:
        return "<20%"
    if dti < 30:
        return "20-29%"
    if dti < 36:
        return "30-35%"
    if dti < 44:
        return "36-43%"
    if dti < 50:
        return "44-49%"
    if dti <= 60:
        return "50-60%"
    return ">60%"


def ltv_bucket(ltv):
    if ltv <= 80:
        return "<=80%"
    if ltv <= 90:
        return "80-90%"
    if ltv <= 95:
        return "90-95%"
    if ltv <= 100:
        return "95-100%"
    return ">100%"


# Same income bands as analysis/lenders.py.
def income_band(income):
    income_k = income / 1000
    if income_k < 50:
        return "<$50k"
    if income_k < 75:
        return "$50-75k"
    if income_k < 100:
        return "$75-100k"
    if income_k < 150:
        return "$100-150k"
    if income_k < 250:
        return "$150-250k"
    return "$250k+"


# Monthly principal + interest on a fixed-rate loan.
def monthly_payment(loan, yearly_rate, years):
    monthly_rate = yearly_rate / 100 / 12
    months = years * 12
    growth = (1 + monthly_rate) ** months
    return loan * monthly_rate * growth / (growth - 1)


# HMDA's debt-to-income includes the new mortgage, so the estimated housing
# payment is added to the applicant's other monthly debts.
def debt_to_income(income, other_debts, housing_payment):
    monthly_income = income / 12
    return 100 * (other_debts + housing_payment) / monthly_income


# Logistic regression score. loan_type is the HMDA code: "1" conventional, "2" FHA, "3" VA, "4" USDA.
def chance_of_approval(county_code, income, loan, home_price, dti, loan_type, manufactured):
    county = db.counties.find_one({"_id": county_code})
    ltv = 100 * loan / home_price

    features = {}
    features["log_income"] = math.log(1 + income / 1000)
    features["log_loan"] = math.log(loan / 1000)
    features["loan_to_income"] = min(loan / income, 10)
    features["manufactured"] = manufactured
    features["county_rate"] = county["county_rate"]
    features["dti_bucket=" + dti_bucket(dti)] = 1
    features["ltv_bucket=" + ltv_bucket(ltv)] = 1
    features["loan_type=" + loan_type] = 1
    features["state_code=" + county["state_code"]] = 1

    # The reference levels (36-43% DTI, <=80% LTV, conventional, TX) have no
    # coefficient, so they add nothing to the score.
    score = model["intercept"]
    for name in features:
        if name in coefficients:
            score = score + coefficients[name] * features[name]
    return 100 / (1 + math.exp(-score))


# State list first; the national list if it has fewer than 3 regular lenders.
def lender_list(state_code, dti, income, manufactured):
    key = state_code + "|" + dti_bucket(dti) + "|" + str(manufactured)
    segment = db.lenders_state.find_one({"_id": key})
    if segment is not None and len(segment["lenders"]) >= 3:
        return "state", segment
    key = dti_bucket(dti) + "|" + income_band(income) + "|" + str(manufactured)
    segment = db.lenders_national.find_one({"_id": key})
    return "national", segment


def print_list(title, source, segment):
    print("\n" + title)
    if segment is None:
        print("  no list for this segment")
        return
    print("  %s list %s: %d applications, %.1f%% approved"
          % (source, segment["_id"], segment["apps"], segment["approval_pct"]))
    if len(segment["lenders"]) == 0:
        print("  no lender had enough applications here to be ranked")
    for lender in segment["lenders"]:
        print("  %d. %s: %.1f%% of %d approved"
              % (lender["rank"], lender["name"], lender["approval_pct"], lender["apps"]))
    for lender in segment["builder_lenders"]:
        print("  builder lender (%s homes): %s, %.1f%% of %d approved"
              % (lender["builder"], lender["name"], lender["approval_pct"], lender["apps"]))


print("\nmodel test cases")
result = chance_of_approval("48201", 100000, 300000, 375000, 40, "1", 0)
print("  Harris County TX, DTI 40%%: %.1f%% (expected 94.7%%)" % result)
result = chance_of_approval("48201", 100000, 300000, 375000, 65, "1", 0)
print("  Harris County TX, DTI 65%%: %.1f%% (expected 16.9%%)" % result)
result = chance_of_approval("34021", 85000, 280000, 290000, 46, "2", 0)
print("  Mercer County NJ, FHA, DTI 46%%: %.1f%% (expected 93.9%%)" % result)

print("\nfull example, computed the same way as the website")
# $100k income, $1,000 a month in other debts, $300k loan on a $375k home.
# The interest rate (6.5%) and taxes + insurance ($500) are example inputs.
payment = monthly_payment(300000, 6.5, 30)
dti = debt_to_income(100000, 1000, payment + 500)
result = chance_of_approval("48201", 100000, 300000, 375000, dti, "1", 0)
print("  payment $%.0f + $500 taxes and insurance + $1,000 debts" % payment)
print("  DTI %.1f%% (%s), chance of approval %.1f%%" % (dti, dti_bucket(dti), result))

source, segment = lender_list("NJ", 40, 85000, 0)
print_list("lenders: New Jersey, DTI 40%, $85k, site-built", source, segment)

source, segment = lender_list("VT", 65, 60000, 0)
print_list("lenders: Vermont, DTI 65%, $60k, site-built", source, segment)

source, segment = lender_list("TX", 15, 40000, 1)
print_list("lenders: Texas, DTI 15%, $40k, manufactured home", source, segment)
