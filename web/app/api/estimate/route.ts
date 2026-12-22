// POST /api/estimate
// Body: { county, income, loan, dti, ltv, loanType, manufactured } (the page computes dti and ltv).
// Returns the estimated chance of approval and the lenders that approved people like this visitor.
// db/check_mongo.py runs the same logic in Python to verify the results.

import { MongoClient } from "mongodb";
import { estimateApproval, getDtiBucket } from "../../approval";

// Document shapes in MongoDB (loaded by db/load_mongo.py).
type Model = {
  _id: string; // "lr"
  intercept: number;
  coefficients: Record<string, number>;
};

type County = {
  _id: string; // 5-digit county code
  state_code: string;
  county_rate: number; // smoothed 2024 approval rate, from model/train_model.py
};

type Lender = {
  name: string;
  approval_pct: number;
  apps: number; // applications in the 1M-row sample
  builder?: string; // set for lenders owned by a home builder
};

// One lender list: the top lenders for one group of similar applicants.
type LenderSegment = {
  _id: string; // "TX|36-43%|0" (state) or "36-43%|$75-100k|0" (national)
  lenders: Lender[];
  builder_lenders: Lender[];
};

// The connection string comes from web/.env.local (never committed to git).
const uri = process.env.MONGODB_URI;
const client = uri ? new MongoClient(uri, { serverSelectionTimeoutMS: 8000 }) : null;

// Same income bands as analysis/lenders.py, used to pick a national list.
function getIncomeBand(income: number) {
  if (income < 50_000) return "<$50k";
  if (income < 75_000) return "$50-75k";
  if (income < 100_000) return "$75-100k";
  if (income < 150_000) return "$100-150k";
  if (income < 250_000) return "$150-250k";
  return "$250k+";
}

export async function POST(request: Request) {
  const input = await request.json().catch(() => null);

  // Reject anything that isn't a real county code and sensible numbers.
  if (
    !input ||
    typeof input.county !== "string" ||
    !/^\d{5}$/.test(input.county) ||
    !Number.isFinite(input.income) ||
    input.income <= 0 ||
    !Number.isFinite(input.loan) ||
    input.loan <= 0 ||
    !Number.isFinite(input.dti) ||
    input.dti < 0 ||
    !Number.isFinite(input.ltv) ||
    input.ltv <= 0 ||
    !["1", "2", "3", "4"].includes(input.loanType) ||
    typeof input.manufactured !== "boolean"
  ) {
    return Response.json({ error: "Check the loan details and county." }, { status: 400 });
  }

  if (!client) {
    return Response.json({ error: "Database connection is not configured." }, { status: 500 });
  }

  try {
    const db = client.db("mortgage_odds");

    // 1. Load the model formula and the visitor's county at the same time.
    const [model, county] = await Promise.all([
      db.collection<Model>("model").findOne({ _id: "lr" }),
      db.collection<County>("counties").findOne({ _id: input.county }),
    ]);

    if (!county) {
      return Response.json({ error: "County not found." }, { status: 404 });
    }

    if (!model) {
      return Response.json({ error: "Approval model is unavailable." }, { status: 503 });
    }

    // 2. Chance of approval from the logistic regression (see approval.ts).
    const approvalPct = estimateApproval(model, {
      income: input.income,
      loan: input.loan,
      dti: input.dti,
      ltv: input.ltv,
      loanType: input.loanType,
      manufactured: input.manufactured,
      stateCode: county.state_code,
      countyRate: county.county_rate,
    });

    // 3. Lender list: first the state list for this DTI range and home type...
    const dtiBucket = getDtiBucket(input.dti);
    const homeType = input.manufactured ? "1" : "0";
    const stateKey = `${county.state_code}|${dtiBucket}|${homeType}`;

    let segment = await db.collection<LenderSegment>("lenders_state").findOne({ _id: stateKey });
    let lenderSource = "state";

    // ...and if the state has fewer than 3 lenders for this group, the national list
    // for the same DTI range, income band and home type.
    if (!segment || segment.lenders.length < 3) {
      const nationalKey = `${dtiBucket}|${getIncomeBand(input.income)}|${homeType}`;
      segment = await db
        .collection<LenderSegment>("lenders_national")
        .findOne({ _id: nationalKey });
      lenderSource = "national";
    }

    return Response.json({
      approvalPct,
      lenderSource: segment ? lenderSource : null,
      lenders: segment?.lenders ?? [],
      builderLenders: segment?.builder_lenders ?? [],
    });
  } catch {
    return Response.json({ error: "Could not calculate the estimate." }, { status: 502 });
  }
}
