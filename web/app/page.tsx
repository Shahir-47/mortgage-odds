// The Mortgage Odds page: a form for the visitor's finances, and the results.
// It runs in the browser ("use client"), works out the monthly payment, DTI and LTV itself,
// and asks the server (app/api/...) for anything that needs MongoDB.
"use client";

import { useEffect, useState } from "react";
import { stateNames } from "./states";

// The number boxes on the form, in the order they appear.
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

type Lender = { name: string; approval_pct: number; apps: number; builder?: string };

type LenderResults = {
  source: "state" | "national" | null; // which list the server picked
  lenders: Lender[];
  builderLenders: Lender[];
};

type CountyData = {
  options: { code: string; name: string }[];
  error: string;
};

export default function Home() {
  // What's on screen. Changing any of these redraws the page.
  const [status, setStatus] = useState(""); // the line under the button
  const [lenderResults, setLenderResults] = useState<LenderResults | null>(null);
  const [state, setState] = useState("TX");
  const [stateCodes, setStateCodes] = useState<string[]>(["TX"]);
  const [stateError, setStateError] = useState("");
  const [countyData, setCountyData] = useState<CountyData | null>(null); // null = loading

  // When the page opens: ask the server which states are in the database.
  useEffect(() => {
    const controller = new AbortController();

    async function loadStates() {
      try {
        const response = await fetch("/api/counties", { signal: controller.signal });
        if (!response.ok) throw new Error("State lookup failed");

        const codes: string[] = await response.json();
        setStateCodes(codes);
      } catch {
        if (!controller.signal.aborted) {
          setStateError("Could not load all states. Refresh to try again.");
        }
      }
    }

    void loadStates();
    return () => controller.abort(); // cancel the request if the page closes first
  }, []);

  // Every time the state changes: load that state's counties.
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
    return () => controller.abort(); // a quick second state change cancels the first request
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
          // Editing any field clears the old answer, so it never shows stale results.
          onChange={() => {
            setStatus("");
            setLenderResults(null);
          }}
          onSubmit={async (event) => {
            event.preventDefault(); // stay on the page instead of reloading it

            const fields = new FormData(event.currentTarget);
            const income = Number(fields.get("income"));
            const debts = Number(fields.get("debts"));
            const loan = Number(fields.get("loan"));
            const homePrice = Number(fields.get("homePrice"));
            const annualRate = Number(fields.get("interestRate"));
            const taxesInsurance = Number(fields.get("taxesInsurance"));
            const years = Number(fields.get("term"));

            // Standard fixed-rate mortgage payment: P * r / (1 - (1 + r)^-n),
            // with r the monthly rate and n the number of months.
            const months = years * 12;
            const monthlyRate = annualRate / 100 / 12;
            const loanPayment =
              monthlyRate === 0
                ? loan / months
                : (loan * monthlyRate) / (1 - (1 + monthlyRate) ** -months);

            // HMDA's DTI includes the new mortgage, so the housing payment is added
            // to the visitor's other debts before dividing by monthly income.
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

            // Ask the server for the chance of approval and the lender list.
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
                setLenderResults({
                  source: result.lenderSource,
                  lenders: result.lenders,
                  builderLenders: result.builderLenders,
                });
                setStatus(`${summary} · Estimated approval: ${result.approvalPct.toFixed(1)}%`);
              }
            } catch {
              setStatus(`${summary} · Could not load the approval estimate. Try again.`);
            }
          }}
        >
          {/* State: picking one reloads the county list */}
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
              {stateCodes.map((code) => (
                <option key={code} value={code}>
                  {stateNames[code] ?? code}
                </option>
              ))}
            </select>
            {stateError && (
              <span role="status" className="mt-2 block text-sm text-red-700">
                {stateError}
              </span>
            )}
          </label>

          {/* County: key={state} resets the choice whenever the state changes */}
          <label className="text-sm font-medium">
            County
            <select key={state} name="county" className={fieldStyle} defaultValue="" required>
              <option value="" disabled>
                {countyData === null ? "Loading counties..." : countyData.error || "Select a county"}
              </option>
              {countyData?.options.map((county) => (
                <option key={county.code} value={county.code}>
                  {county.name}
                </option>
              ))}
            </select>
          </label>

          {/* Income, debts, loan, home price, rate, taxes and insurance, term */}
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

          {/* Values are HMDA's loan_type codes, which the model expects */}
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

        {/* Results: only shown after a successful estimate */}
        {lenderResults && (
          <section className="mt-6 rounded-2xl bg-white p-6 shadow-sm">
            <h2 className="text-xl font-semibold">Historical lender approval rates</h2>
            {/* Limitation: credit scores are not in public HMDA data */}
            <p className="mt-2 text-sm text-slate-600">
              The model estimate is based on historical applications and does not include credit
              scores.
            </p>

            {lenderResults.source && (
              <p className="mt-2 text-sm text-slate-600">
                {lenderResults.source === "state" ? "State comparison" : "National comparison"}
              </p>
            )}

            {/* Ranked lenders, with the number of applications so the rate can be judged */}
            {lenderResults.lenders.length === 0 ? (
              <p className="mt-4">No ranked lenders are available for this group.</p>
            ) : (
              <ol className="mt-4 list-decimal space-y-2 pl-5">
                {lenderResults.lenders.map((lender, index) => (
                  <li key={`${lender.name}-${index}`}>
                    {lender.name} · {lender.approval_pct.toFixed(1)}% approved ·{" "}
                    {lender.apps.toLocaleString("en-US")} applications
                  </li>
                ))}
              </ol>
            )}

            {/* Lenders owned by home builders, listed apart: they mostly lend on their own homes */}
            {lenderResults.builderLenders.length > 0 && (
              <>
                <h3 className="mt-6 font-semibold">Builder-affiliated lenders</h3>
                <ul className="mt-2 list-disc space-y-2 pl-5">
                  {lenderResults.builderLenders.map((lender, index) => (
                    <li key={`${lender.name}-${index}`}>
                      {lender.name}
                      {lender.builder ? ` (${lender.builder})` : ""} ·{" "}
                      {lender.approval_pct.toFixed(1)}% approved ·{" "}
                      {lender.apps.toLocaleString("en-US")} applications
                    </li>
                  ))}
                </ul>
              </>
            )}
          </section>
        )}
      </div>
    </main>
  );
}
