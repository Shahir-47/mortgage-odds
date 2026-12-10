"use client";

import { useEffect, useState } from "react";

const numberFields = [
  { name: "income", label: "Annual income ($)", min: 1 },
  { name: "debts", label: "Monthly debt payments ($)", min: 0 },
  { name: "loan", label: "Loan amount ($)", min: 1 },
  { name: "homePrice", label: "Home price ($)", min: 1 },
  { name: "interestRate", label: "Annual interest rate (%)", min: 0 },
  { name: "taxesInsurance", label: "Monthly property tax and insurance ($)", min: 0 },
  { name: "term", label: "Loan term (years)", min: 1, defaultValue: 30, step: 1 },
];

const fieldStyle =
  "mt-2 w-full rounded-lg border border-slate-300 bg-white px-3 py-2.5 text-slate-950";

export default function Home() {
  const [status, setStatus] = useState("");
  const [state, setState] = useState("TX");
  const [countyData, setCountyData] = useState<{
  options: { code: string; name: string }[];
  error: string;
} | null>(null);

useEffect(() => {
  const controller = new AbortController();

  async function loadCounties() {
    try {
      const response = await fetch(`/api/counties?state=${state}`, {
        signal: controller.signal,
      });

      if (!response.ok) throw new Error("County lookup failed");

      const options = await response.json();
      setCountyData({ options, error: "" });
    } catch {
      if (!controller.signal.aborted) {
        setCountyData({ options: [], error: "Could not load counties. Refresh to try again." });
      }
    }
  }

  void loadCounties();
  return () => controller.abort();
}, [state]);

  return (
    <main className="min-h-screen bg-slate-100 px-4 py-12 text-slate-950">
      <div className="mx-auto max-w-3xl">
        <h1 className="text-4xl font-bold tracking-tight">Mortgage Odds</h1>
        <p className="mt-3 text-slate-600">
          Enter your income, monthly debts, and home loan details.
        </p>

        <form
          className="mt-8 grid gap-5 rounded-2xl bg-white p-6 shadow-sm sm:grid-cols-2"
          onChange={() => setStatus("")}
          onSubmit={async (event) => {
            event.preventDefault();

            const fields = new FormData(event.currentTarget);
            const income = Number(fields.get("income"));
            const debts = Number(fields.get("debts"));
            const loan = Number(fields.get("loan"));
            const homePrice = Number(fields.get("homePrice"));
            const annualRate = Number(fields.get("interestRate"));
            const taxesInsurance = Number(fields.get("taxesInsurance"));
            const years = Number(fields.get("term"));

            const months = years * 12;
            const monthlyRate = annualRate / 100 / 12;
            const loanPayment = monthlyRate === 0
              ? loan / months
              : loan * monthlyRate / (1 - (1 + monthlyRate) ** -months);

            const housingPayment = loanPayment + taxesInsurance;
            const dti = ((debts + housingPayment) / (income / 12)) * 100;
            const ltv = (loan / homePrice) * 100;

            const dollars = new Intl.NumberFormat("en-US", {
              style: "currency",
              currency: "USD",
            });

            const summary =
              `Monthly loan payment: ${dollars.format(loanPayment)} · ` +
              `Total monthly housing cost: ${dollars.format(housingPayment)} · ` +
              `DTI: ${dti.toFixed(1)}% · LTV: ${ltv.toFixed(1)}%`;

            setStatus(`${summary} · Calculating approval estimate...`);

            try {
              const response = await fetch("/api/estimate", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({
                  county: fields.get("county"),
                  income,
                  loan,
                  dti,
                  ltv,
                  loanType: fields.get("loanType"),
                  manufactured: fields.has("manufactured"),
                }),
              });

              const result = await response.json();

              if (!response.ok) {
                setStatus(`${summary} · ${result.error || "Could not calculate the estimate."}`);
              } else {
                setStatus(
                  `${summary} · Estimated approval: ${result.approvalPct.toFixed(1)}%`
                );
              }
            } catch {
              setStatus(`${summary} · Could not load the approval estimate. Try again.`);
            }
          }}
        >
          <label className="text-sm font-medium">
            State
            <select
              name="state"
              className={fieldStyle}
              value={state}
              onChange={(event) => {
                setCountyData(null);
                setState(event.target.value);
              }}
              required
            >
              <option value="TX">Texas</option>
              <option value="NJ">New Jersey</option>
              <option value="NY">New York</option>
            </select>
          </label>

          <label className="text-sm font-medium">
          County
          <select key={state} name="county" className={fieldStyle} defaultValue="" required>
            <option value="" disabled>
              {countyData === null
                ? "Loading counties..."
                : countyData.error || "Select a county"}
            </option>
            {countyData?.options.map((county) => (
              <option key={county.code} value={county.code}>
                {county.name}
              </option>
            ))}
          </select>
        </label>

          {numberFields.map(({ name, label, min, defaultValue, step }) => (
            <label key={name} className="text-sm font-medium">
              {label}
              <input
                className={fieldStyle}
                name={name}
                type="number"
                min={min}
                step={step ?? 0.01}
                defaultValue={defaultValue}
                required
              />
            </label>
          ))}

          <label className="text-sm font-medium">
            Loan type
            <select name="loanType" className={fieldStyle}>
              <option value="1">Conventional</option>
              <option value="2">FHA</option>
              <option value="3">VA</option>
              <option value="4">USDA</option>
            </select>
          </label>

          <label className="flex items-center gap-2 text-sm sm:col-span-2">
            <input type="checkbox" name="manufactured" />
            Manufactured home
          </label>

          <div className="sm:col-span-2">
            <button
              type="submit"
              className="rounded-lg bg-blue-700 px-5 py-3 font-semibold text-white hover:bg-blue-800"
            >
              Estimate approval
            </button>
            <p role="status" className="mt-3 text-sm text-slate-600">
              {status}
            </p>
          </div>
        </form>
      </div>
    </main>
  );
}