// The approval model from step 5 (model/train_model.py), rewritten in TypeScript.
// The logistic regression coefficients live in MongoDB (collection "model", _id "lr");
// this file turns a visitor's numbers into the same 71 inputs Spark used and scores them.

type ApprovalModel = {
  intercept: number;
  coefficients: Record<string, number>; // e.g. "dti_bucket=>60%": -4.48
};

type ApprovalInputs = {
  income: number; // yearly, in dollars
  loan: number; // loan amount, in dollars
  dti: number; // debt-to-income, in percent (already includes the new mortgage payment)
  ltv: number; // loan-to-value, in percent
  loanType: string; // HMDA code: 1 conventional, 2 FHA, 3 VA, 4 USDA
  manufactured: boolean;
  stateCode: string; // two letters, e.g. "TX"
  countyRate: number; // the county's smoothed 2024 approval rate (0-1)
};

// Same DTI ranges as etl/clean_sample.py. HMDA reports exact values only from 36 to 49,
// so a visitor's 40.8% lands in "36-43%", just like a 40 or 41 in the data.
export function getDtiBucket(dti: number) {
  if (dti < 20) return "<20%";
  if (dti < 30) return "20-29%";
  if (dti < 36) return "30-35%";
  if (dti < 44) return "36-43%";
  if (dti < 50) return "44-49%";
  if (dti <= 60) return "50-60%";
  return ">60%";
}

// Same LTV ranges as etl/clean_sample.py.
function getLtvBucket(ltv: number) {
  if (ltv <= 80) return "<=80%";
  if (ltv <= 90) return "80-90%";
  if (ltv <= 95) return "90-95%";
  if (ltv <= 100) return "95-100%";
  return ">100%";
}

// Returns the estimated chance of approval in percent (0-100).
export function estimateApproval(model: ApprovalModel, input: ApprovalInputs) {
  // The 5 numeric inputs, computed exactly as in train_model.py, plus a 1 for each
  // category the visitor falls in (one-hot encoding). Every other category counts as 0.
  const features: Record<string, number> = {
    log_income: Math.log1p(input.income / 1000), // income in $ thousands
    log_loan: Math.log(input.loan / 1000), // loan in $ thousands
    loan_to_income: Math.min(input.loan / input.income, 10), // capped at 10, like training
    manufactured: Number(input.manufactured),
    county_rate: input.countyRate,
    [`dti_bucket=${getDtiBucket(input.dti)}`]: 1,
    [`ltv_bucket=${getLtvBucket(input.ltv)}`]: 1,
    [`loan_type=${input.loanType}`]: 1,
    [`state_code=${input.stateCode}`]: 1,
  };

  // score = intercept + sum(coefficient x input). The reference levels (36-43% DTI, <=80% LTV,
  // conventional loan, Texas) have no coefficient, so "?? 0" leaves them out, as in training.
  let score = model.intercept;
  for (const [feature, value] of Object.entries(features)) {
    score += (model.coefficients[feature] ?? 0) * value;
  }

  // The logistic function turns the score into a probability.
  return 100 / (1 + Math.exp(-score));
}
