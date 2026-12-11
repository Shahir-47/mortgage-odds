type ApprovalModel = {
  intercept: number;
  coefficients: Record<string, number>;
};

type ApprovalInputs = {
  income: number;
  loan: number;
  dti: number;
  ltv: number;
  loanType: string;
  manufactured: boolean;
  stateCode: string;
  countyRate: number;
};

export function getDtiBucket(dti: number) {
  if (dti < 20) return "<20%";
  if (dti < 30) return "20-29%";
  if (dti < 36) return "30-35%";
  if (dti < 44) return "36-43%";
  if (dti < 50) return "44-49%";
  if (dti <= 60) return "50-60%";
  return ">60%";
}

function getLtvBucket(ltv: number) {
  if (ltv <= 80) return "<=80%";
  if (ltv <= 90) return "80-90%";
  if (ltv <= 95) return "90-95%";
  if (ltv <= 100) return "95-100%";
  return ">100%";
}

export function estimateApproval(model: ApprovalModel, input: ApprovalInputs) {
  const features: Record<string, number> = {
    log_income: Math.log1p(input.income / 1000),
    log_loan: Math.log(input.loan / 1000),
    loan_to_income: Math.min(input.loan / input.income, 10),
    manufactured: Number(input.manufactured),
    county_rate: input.countyRate,
    [`dti_bucket=${getDtiBucket(input.dti)}`]: 1,
    [`ltv_bucket=${getLtvBucket(input.ltv)}`]: 1,
    [`loan_type=${input.loanType}`]: 1,
    [`state_code=${input.stateCode}`]: 1,
  };

  let score = model.intercept;
  for (const [feature, value] of Object.entries(features)) {
    score += (model.coefficients[feature] ?? 0) * value;
  }

  return 100 / (1 + Math.exp(-score));
}