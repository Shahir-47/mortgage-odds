import { MongoClient } from "mongodb";
import { estimateApproval } from "../../approval";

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

    return Response.json({ approvalPct });
  } catch {
    return Response.json({ error: "Could not calculate the estimate." }, { status: 502 });
  }
}