"""
Step 4 charts: turn the small CSV tables from analysis.py (+ the API trend file) into one
interactive Plotly page. Uses only the Python standard library; Plotly runs in the browser.

Run on your LAPTOP after copying the cluster tables into results/analysis/:
    python analysis/make_charts.py      -> results/analysis/charts.html
Open charts.html in a browser; every chart has a camera icon ("Download plot as png")
for the report. Charts whose CSV is missing are skipped.
"""
import csv
import json
import os
import re

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.environ.get("CHART_DATA", os.path.join(HERE, "..", "results", "analysis"))
OUT = os.path.join(DATA, "charts.html")

BLUE, RED, GRAY = "#2a78d6", "#e34948", "#f0efec"
SEQ_BLUE = [[0, "#cde2fb"], [0.5, "#3987e5"], [1, "#0d366b"]]
DIVERGING = [[0, "#1c5cab"], [0.5, GRAY], [1, "#c23434"]]     # blue = better, red = worse
FONT = {"family": "Inter, Segoe UI, Arial, sans-serif", "size": 13, "color": "#0b0b0b"}
COUNTY_GEOJSON = "https://cdn.jsdelivr.net/gh/plotly/datasets@master/geojson-counties-fips.json"


def load(name):
    path = os.path.join(DATA, name + ".csv")
    if not os.path.exists(path):
        print("skip (missing):", name + ".csv")
        return None
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def label(s):
    """'3: $75-100k' -> '$75-100k' (the number only forces the sort order)."""
    return re.sub(r"^\d+: ", "", s or "")


def fnum(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


charts = []   # (question, title, takeaway, traces, layout)


def base_layout(**kw):
    lay = {"font": FONT, "paper_bgcolor": "#fcfcfb", "plot_bgcolor": "#fcfcfb",
           "margin": {"l": 70, "r": 30, "t": 20, "b": 60}, "height": 380,
           "xaxis": {"gridcolor": "#e8e7e3", "zeroline": False},
           "yaxis": {"gridcolor": "#e8e7e3", "zeroline": False},
           "hoverlabel": {"bgcolor": "white", "font": FONT}}
    lay.update(kw)
    return lay


def bar_chart(name, q, title, takeaway, xtitle, drop_missing=True):
    rows = load(name)
    if not rows:
        return
    rows = [r for r in rows if not (drop_missing and label(r["band"]) in ("Missing", "Exempt", ""))]
    x = [label(r["band"]) for r in rows]
    y = [fnum(r["approval_pct"]) for r in rows]
    n = [int(float(r["apps"])) for r in rows]
    trace = {"type": "bar", "x": x, "y": y, "marker": {"color": BLUE},
             "customdata": n, "text": ["%.0f%%" % v for v in y], "textposition": "outside",
             "hovertemplate": "%{x}<br>Approval %{y:.1f}%<br>%{customdata:,} applications<extra></extra>"}
    lo = min(y)
    charts.append((q, title, takeaway, [trace],
                   base_layout(xaxis={"title": xtitle, "type": "category"},
                               yaxis={"title": "Approval rate (%)", "range": [max(0, lo - 15), 100],
                                      "gridcolor": "#e8e7e3"},
                               bargap=0.35)))


# ------------------------------------------------------------------ Q1
bar_chart("q1_by_income", "Q1", "Approval rate by applicant income",
          "Under $50k: 59% approved. $150k and up: about 94%. Most of the gain comes before $100k.", "Household income")
bar_chart("q1_by_dti", "Q1", "Approval rate by debt-to-income ratio",
          "Flat around 90-92% from 20% to 49%, drops to 77% at 50-60%, and collapses to 12% above 60%.", "Debt-to-income ratio")
bar_chart("q1_by_loan_to_income", "Q1", "Approval rate by loan size relative to income",
          "About 89-90% approved at 2-4x income; only 62% at 5x or more.", "Loan amount / annual income")
bar_chart("q1_by_loan_amount", "Q1", "Approval rate by loan amount",
          "Small loans (under $150k) are approved least, 63%, many are manufactured homes. Above $250k it is about 91%.", "Loan amount")
bar_chart("q1_by_loan_type", "Q1", "Approval rate by loan type",
          "VA loans are approved most (92%); conventional loans least (84%).", "Loan type")

rows = load("q1_by_state")
if rows:
    charts.append(("Q1", "Approval rate by state (1M-row sample, 2024 + 2025)",
                   "Lowest: Mississippi (72%), Louisiana (74%), Kentucky (78%). Hover a state for details.",
                   [{"type": "choropleth", "locationmode": "USA-states",
                     "locations": [r["state_code"] for r in rows],
                     "z": [fnum(r["approval_pct"]) for r in rows],
                     "customdata": [int(float(r["apps"])) for r in rows],
                     "colorscale": SEQ_BLUE, "colorbar": {"title": "Approval %"},
                     "marker": {"line": {"color": "white", "width": 1}},
                     "hovertemplate": "%{location}<br>Approval %{z:.1f}%<br>%{customdata:,} applications<extra></extra>"}],
                   base_layout(geo={"scope": "usa", "bgcolor": "#fcfcfb"}, height=460,
                               margin={"l": 0, "r": 0, "t": 10, "b": 0})))

rows = load("q1_by_county_mr")
if rows:
    charts.append(("Q1", "Approval rate by county (from the MapReduce counts, counties with 30+ applications)",
                   "Gray counties had fewer than 30 applications in the sample. The lowest-approval counties are mostly rural Kentucky. Color scale capped at 50-95%.",
                   [{"type": "choropleth", "geojson": COUNTY_GEOJSON,
                     "locations": [r["county_code"].zfill(5) for r in rows],
                     "z": [fnum(r["approval_pct"]) for r in rows],
                     "customdata": [int(float(r["apps"])) for r in rows],
                     "zmin": 50, "zmax": 95,
                     "colorscale": SEQ_BLUE, "colorbar": {"title": "Approval %"},
                     "marker": {"line": {"width": 0}},
                     "hovertemplate": "County %{location}<br>Approval %{z:.1f}%<br>%{customdata:,} applications<extra></extra>"}],
                   base_layout(geo={"scope": "usa", "bgcolor": "#fcfcfb", "showland": True,
                                    "landcolor": "#e8e7e3"}, height=460,
                               margin={"l": 0, "r": 0, "t": 10, "b": 0})))

# ------------------------------------------------------------------ Q2
rows = load("q2_dti_ltv_grid")
if rows:
    dtis = sorted({r["dti"] for r in rows})
    ltvs = sorted({r["ltv"] for r in rows})
    cell = {(r["dti"], r["ltv"]): r for r in rows}
    z = [[fnum(cell[(d, l)]["approval_pct"]) if (d, l) in cell else None for l in ltvs] for d in dtis]
    n = [[int(float(cell[(d, l)]["apps"])) if (d, l) in cell else 0 for l in ltvs] for d in dtis]
    charts.append(("Q2", "Approval rate by debt-to-income x loan-to-value",
                   "Debt-to-income matters most: above 60% DTI, approval is under 25% at every LTV. Loan-to-value matters mainly at the extremes (over 100%).",
                   [{"type": "heatmap", "x": [label(l) for l in ltvs], "y": [label(d) for d in dtis],
                     "z": z, "customdata": n, "colorscale": SEQ_BLUE, "xgap": 2, "ygap": 2,
                     "colorbar": {"title": "Approval %"},
                     "texttemplate": "%{z:.0f}", "textfont": {"size": 12},
                     "hovertemplate": "DTI %{y}, LTV %{x}<br>Approval %{z:.1f}%<br>%{customdata:,} applications<extra></extra>"}],
                   base_layout(xaxis={"title": "Loan-to-value ratio", "type": "category"},
                               yaxis={"title": "Debt-to-income ratio", "type": "category", "autorange": "reversed"},
                               height=440)))

rows = load("q2_denial_reasons")
if rows:
    rows = sorted(rows, key=lambda r: fnum(r["pct_of_denials"]))
    colors = [RED if r["reason"] == "Credit history" else BLUE for r in rows]
    charts.append(("Q2", "Why denied applications were denied (share of denials citing each reason)",
                   "Red = credit history, the part of the decision our model cannot see (no credit score in public HMDA). "
                   "Lenders can list up to four reasons, so shares add to more than 100%.",
                   [{"type": "bar", "orientation": "h", "y": [r["reason"] for r in rows],
                     "x": [fnum(r["pct_of_denials"]) for r in rows], "marker": {"color": colors},
                     "text": ["%.1f%%" % fnum(r["pct_of_denials"]) for r in rows], "textposition": "outside",
                     "customdata": [int(float(r["denials_citing"])) for r in rows],
                     "hovertemplate": "%{y}<br>%{x:.1f}% of denials<br>%{customdata:,} denials<extra></extra>"}],
                   base_layout(xaxis={"title": "% of denied applications", "gridcolor": "#e8e7e3"},
                               margin={"l": 190, "r": 40, "t": 20, "b": 60}, height=400)))

# ------------------------------------------------------------------ Q3
rows = load("q3_lenders_overall_mr")
if rows:
    charts.append(("Q3", "Lender size vs approval rate (MapReduce counts, lenders with 500+ applications)",
                   "Each dot is a lender. Most big lenders approve 85-97%. The big low outliers are manufactured-home lenders: 21st Mortgage (29%), Vanderbilt (31%), Triad (45%).",
                   [{"type": "scatter", "mode": "markers",
                     "x": [int(float(r["apps"])) for r in rows], "y": [fnum(r["approval_pct"]) for r in rows],
                     "text": [r["lender_name"] for r in rows],
                     "marker": {"color": BLUE, "size": 9, "opacity": 0.75, "line": {"color": "white", "width": 1}},
                     "hovertemplate": "%{text}<br>%{x:,} applications<br>Approval %{y:.1f}%<extra></extra>"}],
                   base_layout(xaxis={"title": "Applications in sample (log scale)", "type": "log",
                                      "gridcolor": "#e8e7e3"},
                               yaxis={"title": "Approval rate (%)", "gridcolor": "#e8e7e3"}, height=440)))

seg = load("q3_lenders_by_segment")

# ------------------------------------------------------------------ Q4
rows = load("q4_state_trend_api")
if rows:
    years = sorted({int(r["year"]) for r in rows})
    # national line = the nationwide rows (state_code US). Adding up the states would leave out
    # applications with no state listed. An older CSV without US rows falls back to the sum.
    us = {int(r["year"]): r for r in rows if r["state_code"] == "US"}
    nat = []
    for y in years:
        if y in us:
            nat.append(100.0 * int(us[y]["denied"]) / int(us[y]["decided"]))
        else:
            yr = [r for r in rows if int(r["year"]) == y and r["state_code"] != "US"]
            nat.append(100.0 * sum(int(r["denied"]) for r in yr) / sum(int(r["decided"]) for r in yr))
    traces = [{"type": "scatter", "mode": "lines+markers+text", "x": years, "y": nat, "name": "HMDA API",
               "line": {"color": BLUE, "width": 2}, "marker": {"size": 9, "color": BLUE},
               "text": ["%.1f%%" % v for v in nat], "textposition": "top center",
               "hovertemplate": "%{x}: %{y:.2f}% denied<extra>HMDA API</extra>"}]
    xc = load("q4_api_crosscheck_raw")
    if xc:
        traces.append({"type": "scatter", "mode": "markers", "name": "Our raw HDFS data (check)",
                       "x": [int(r["year"]) for r in xc], "y": [fnum(r["denial_pct"]) for r in xc],
                       "marker": {"size": 14, "color": "rgba(0,0,0,0)", "line": {"color": "#eb6834", "width": 2}},
                       "hovertemplate": "%{x}: %{y:.2f}% denied<extra>our raw data</extra>"})
    charts.append(("Q4", "National denial rate for home-purchase applications, 2021-2025",
                   "Denials rose after mortgage rates jumped in 2022, peaked in 2023, and eased in 2024-2025. "
                   "Orange rings = the same number computed by Spark from our own raw 2024 and 2025 files.",
                   traces,
                   base_layout(xaxis={"title": "Year", "dtick": 1, "gridcolor": "#e8e7e3"},
                               yaxis={"title": "Denied (% of decided)", "gridcolor": "#e8e7e3",
                                      "range": [min(nat) - 1.5, max(nat) + 1.5]},
                               legend={"orientation": "h", "y": -0.2})))

    by = {(r["state_code"], int(r["year"])): fnum(r["denial_rate"]) for r in rows}
    states = sorted({r["state_code"] for r in rows if r["state_code"] not in ("PR", "US")})
    first, last = years[0], years[-1]
    change = [100 * (by[(s, last)] - by[(s, first)]) for s in states]
    m = max(abs(c) for c in change)
    charts.append(("Q4", "Change in denial rate by state, %d to %d (percentage points)" % (first, last),
                   "Red = denials rose, blue = denials fell.",
                   [{"type": "choropleth", "locationmode": "USA-states", "locations": states, "z": change,
                     "zmin": -m, "zmax": m, "colorscale": DIVERGING, "colorbar": {"title": "pts"},
                     "marker": {"line": {"color": "white", "width": 1}},
                     "customdata": [[100 * by[(s, first)], 100 * by[(s, last)]] for s in states],
                     "hovertemplate": "%{location}<br>" + str(first) + ": %{customdata[0]:.1f}%<br>" + str(last)
                                      + ": %{customdata[1]:.1f}%<br>Change %{z:+.1f} pts<extra></extra>"}],
                   base_layout(geo={"scope": "usa", "bgcolor": "#fcfcfb"}, height=460,
                               margin={"l": 0, "r": 0, "t": 10, "b": 0})))

rows = load("q4_county_change_2024_2025")
if rows:
    ch = [fnum(r["change_pts"]) for r in rows]
    m = max(abs(c) for c in ch) if ch else 1
    m = min(m, 10)
    charts.append(("Q4", "Change in denial rate by county, 2024 to 2025 (full raw data, counties with 200+ decisions)",
                   "Red = denials rose, blue = denials fell. Color scale capped at +/-10 points.",
                   [{"type": "choropleth", "geojson": COUNTY_GEOJSON,
                     "locations": [r["county_code"].zfill(5) for r in rows], "z": ch,
                     "zmin": -m, "zmax": m, "colorscale": DIVERGING, "colorbar": {"title": "pts"},
                     "marker": {"line": {"width": 0}},
                     "customdata": [[fnum(r["denial_pct_2024"]), fnum(r["denial_pct_2025"])] for r in rows],
                     "hovertemplate": "County %{location}<br>2024: %{customdata[0]:.1f}%<br>2025: "
                                      "%{customdata[1]:.1f}%<br>Change %{z:+.1f} pts<extra></extra>"}],
                   base_layout(geo={"scope": "usa", "bgcolor": "#fcfcfb", "showland": True,
                                    "landcolor": "#e8e7e3"}, height=460,
                               margin={"l": 0, "r": 0, "t": 10, "b": 0})))

# ------------------------------------------------------------------ page
sections = []
for i, (q, title, take, traces, layout) in enumerate(charts):
    sections.append('<section><p class="q">%s</p><h2>%s</h2><p class="take">%s</p>'
                    '<div id="c%d" class="chart"></div></section>' % (q, title, take, i))
plots = "\n".join("Plotly.newPlot('c%d', %s, %s, {responsive: true, displaylogo: false});"
                  % (i, json.dumps(t), json.dumps(l)) for i, (_, _, _, t, l) in enumerate(charts))

seg_html = ""
if seg:
    seg_rows = [r for r in seg if int(r["rank_in_segment"]) <= 3]
    seg_html = ("<section><p class='q'>Q3</p><h2>Top 3 lenders for similar applicants</h2>"
                "<p class='take'>Within each debt-to-income x income segment, lenders with 50+ applications, "
                "ranked by approval rate. Full top-10 list: q3_lenders_by_segment.csv.</p>"
                "<div class='tablewrap'><table><thead><tr><th>Debt-to-income</th><th>Income</th><th>#</th>"
                "<th>Lender</th><th>Applications</th><th>Approval</th></tr></thead><tbody>"
                + "".join("<tr><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s%%</td></tr>"
                          % (label(r["dti"]), label(r["income_band"]), r["rank_in_segment"],
                             r["lender_name"], format(int(float(r["apps"])), ","), r["approval_pct"])
                          for r in seg_rows)
                + "</tbody></table></div></section>")

html = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Mortgage Odds Analysis</title>
<script src="https://cdn.jsdelivr.net/npm/plotly.js-dist-min@2.35.2/plotly.min.js"></script>
<style>
body{margin:0;background:#fcfcfb;color:#0b0b0b;font-family:Inter,"Segoe UI",Arial,sans-serif}
main{max-width:1000px;margin:0 auto;padding:24px 16px 64px}
h1{font-size:26px;font-weight:600;margin:0 0 4px} .sub{color:#52514e;margin:0 0 28px}
section{border-top:1px solid #e8e7e3;padding:22px 0}
h2{font-size:18px;font-weight:600;margin:2px 0 4px} .q{margin:0;color:#2a78d6;font-weight:600;font-size:13px}
.take{margin:0 0 10px;color:#52514e} .chart{width:100%%}
.tablewrap{overflow-x:auto} table{border-collapse:collapse;width:100%%;font-size:13px}
th,td{text-align:left;padding:6px 8px;border-bottom:1px solid #e8e7e3} th{color:#52514e;font-weight:600}
</style></head><body><main>
<h1>Mortgage Odds: analysis charts</h1>
<p class="sub">HMDA 2024 + 2025 home-purchase applications (1M-row sample unless noted). Q1-Q4 are the research
questions in the proposal. Use the camera icon on a chart to save it as PNG.</p>
%s
%s
</main><script>
%s
</script></body></html>""" % ("\n".join(sections), seg_html, plots)

with open(OUT, "w", encoding="utf-8") as f:
    f.write(html)
print("wrote %d charts to %s" % (len(charts) + (1 if seg_html else 0), os.path.abspath(OUT)))
