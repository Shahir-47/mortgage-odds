#!/usr/bin/env python3
"""
Step 3 MAPPER: reads the cleaned sample (hmda/clean/sample_tsv), one application per line:
    year \t state_code \t county_code \t lei \t lender_name \t approved

For every application it emits two records (key \t applications \t approved):
    county|<year>|<county_code>              1   0-or-1
    lender|<year>|<lei>|<lender_name>        1   0-or-1
Hadoop then sorts by key and sends all records with the same key to one reducer.
"""
import sys

for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")
    if len(parts) != 6:
        continue                                   # skip malformed lines
    year, state, county, lei, name, approved = [p.strip().strip('"') for p in parts]
    if approved not in ("0", "1"):
        continue
    if county:
        print("county|%s|%s\t1\t%s" % (year, county, approved))
    if lei:
        print("lender|%s|%s|%s\t1\t%s" % (year, lei, name.replace("|", "/"), approved))
