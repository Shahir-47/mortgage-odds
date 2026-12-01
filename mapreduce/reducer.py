#!/usr/bin/env python3
"""
Step 3 REDUCER (also used as the COMBINER): input arrives sorted by key:
    key \t applications \t approved
It adds up both numbers for each key and outputs:
    key \t total_applications \t total_approved
Because input and output have the same format, Hadoop can also run it as a
combiner (a mini-reducer on each mapper's output) to send less data over the network.
"""
import sys

current_key, apps, approved = None, 0, 0

for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")
    if len(parts) != 3:
        continue
    key, a, b = parts
    try:
        a, b = int(a), int(b)
    except ValueError:
        continue
    if key != current_key:
        if current_key is not None:
            print("%s\t%d\t%d" % (current_key, apps, approved))
        current_key, apps, approved = key, 0, 0
    apps += a
    approved += b

if current_key is not None:
    print("%s\t%d\t%d" % (current_key, apps, approved))
