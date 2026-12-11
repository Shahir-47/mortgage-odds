import { MongoClient } from "mongodb";
import { estimateApproval, getDtiBucket } from "../../approval";
type Model = {
  _id: string;
  intercept: number;
  coefficients: Record<string, number>;
};

type County = {
  _id: string;
  state_code: string;
  county_rate: number;
};

const uri = process.env.MONGODB_URI;
const client = uri
  ? new MongoClient(uri, { serverSelectionTimeoutMS: 8000 })
  : null;

export async function POST(request: Request) {
  const input = await request.json().catch(() => null);

  if (
    !input ||
    typeof input.county !== "string" ||
    !/^\d{5}$/.test(input.county) ||
    !Number.isFinite(input.income) || input.income <= 0 ||
    !Number.isFinite(input.loan) || input.loan <= 0 ||
    !Number.isFinite(input.dti) || input.dti < 0 ||
    !Number.isFinite(input.ltv) || input.ltv <= 0 ||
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

    const dtiBucket = getDtiBucket(input.dti);
    const homeType = input.manufactured ? "1" : "0";
    const stateKey = `${county.state_code}|${dtiBucket}|${homeType}`;

    type Lender = {
    name: string;
    approval_pct: number;
    apps: number;
    builder?: string;
    };

    type LenderSegment = {
    _id: string;
    lenders: Lender[];
    builder_lenders: Lender[];
    };

    let segment = await db
    .collection<LenderSegment>("lenders_state")
    .findOne({ _id: stateKey });
    let lenderSource = "state";

    if (!segment || segment.lenders.length < 3) {
    const incomeBand =
        input.income < 50_000 ? "<$50k" :
        input.income < 75_000 ? "$50-75k" :
        input.income < 100_000 ? "$75-100k" :
        input.income < 150_000 ? "$100-150k" :
        input.income < 250_000 ? "$150-250k" : "$250k+";

    const nationalKey = `${dtiBucket}|${incomeBand}|${homeType}`;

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