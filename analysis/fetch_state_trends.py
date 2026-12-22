"""
Step 4 (Question 4): yearly approval/denial counts per state, 2021-2025, from the
HMDA Data Browser API (https://ffiec.cfpb.gov/documentation/api/data-browser/).

The API allows at most two filters, so the definition here is:
    home purchase (loan_purposes=1) AND decided (actions_taken=1,2,3)
The other step 2 filters (owner-occupied, first lien, ...) are not applied, so these rates
cover all home-purchase decisions. analysis.py checks the 2024 and 2025 numbers against
the raw HDFS data using the same definition.

The national numbers come from the API's nationwide endpoint (rows with state_code US).
Adding up the states would leave out applications with no state listed (about 1%, of which
about two thirds were denied) and understate the national rate by 0.3 to 0.6 points.

Usage (any machine with internet access):
    python fetch_state_trends.py            -> results/analysis/q4_state_trend_api.csv
"""
import csv
import gzip
import json
import os
import sys
import time
import urllib.request

API = "https://ffiec.cfpb.gov/v2/data-browser-api/view/aggregations"
NATIONWIDE_API = "https://ffiec.cfpb.gov/v2/data-browser-api/view/nationwide/aggregations"
YEARS = [2021, 2022, 2023, 2024, 2025]
STATES = ("AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO "
          "MT NE NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY PR").split()

out_path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "..", "results", "analysis", "q4_state_trend_api.csv")
os.makedirs(os.path.dirname(out_path), exist_ok=True)


def fetch(state, year, tries=4):
    if state == "US":                                # the whole country, incl. applications with no state
        url = "%s?years=%d&actions_taken=1,2,3&loan_purposes=1" % (NATIONWIDE_API, year)
    else:
        url = "%s?states=%s&years=%d&actions_taken=1,2,3&loan_purposes=1" % (API, state, year)
    req = urllib.request.Request(url)               # default headers; the API rejects custom ones (403)
    for attempt in range(tries):
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                body = r.read()
            if body[:2] == b"\x1f\x8b":              # server sometimes gzips the reply
                body = gzip.decompress(body)
            return json.loads(body.decode("utf-8"))["aggregations"]
        except Exception as e:                       # network hiccup / rate limit -> retry
            if attempt == tries - 1:
                raise
            print("  retry %s %d (%s)" % (state, year, e), flush=True)
            time.sleep(3 * (attempt + 1))


rows = []
for year in YEARS:
    for st in STATES + ["US"]:
        counts = {a["actions_taken"]: a["count"] for a in fetch(st, year)}
        originated, approved_na, denied = counts.get("1", 0), counts.get("2", 0), counts.get("3", 0)
        decided = originated + approved_na + denied
        rows.append({"year": year, "state_code": st, "decided": decided,
                     "approved": originated + approved_na, "denied": denied,
                     "denial_rate": round(denied / decided, 4) if decided else None})
        time.sleep(0.15)                             # limit the request rate on the public API
    us = rows[-1]                                    # the nationwide row for this year
    print("%d: %s decided home-purchase applications, national denial rate %.2f%%"
          % (year, format(us["decided"], ","), 100.0 * us["denied"] / us["decided"]), flush=True)

with open(out_path, "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
    w.writeheader()
    w.writerows(rows)
print("wrote", len(rows), "rows to", os.path.abspath(out_path))
