# Mortgage Odds website (step 7)

This is the website for our project. You enter your county, income, monthly debts and loan details, and it shows:

- your monthly payment, debt-to-income (DTI) and loan-to-value (LTV),
- your estimated chance of approval from our logistic regression model (step 5), and
- the lenders that most often approved people like you, in your state or nationally.

It's built with Next.js and reads everything from our MongoDB Atlas database (step 6). How each file works is
explained in [`docs/CODE_GUIDE.md`](../docs/CODE_GUIDE.md) (Step 7).

## Running it on your laptop

You need Node.js 20 or newer.

1. Install the packages:

   ```bash
   cd web
   npm install
   ```

2. Create a file called `web/.env.local` with one line, using the read-only connection string from Shahir:

   ```
   MONGODB_URI=mongodb+srv://<user>:<password>@cluster0.t2ozmej.mongodb.net/
   ```

   `.env.local` is ignored by git. Never commit the connection string or paste it into code.

3. Start the site and open http://localhost:3000:

   ```bash
   npm run dev
   ```

To check that everything compiles, run `npm run build` and `npm run lint`.

## Quick check

Texas → Harris County, $100,000 income, $300,000 loan, $375,000 home price (20% down), conventional loan,
with debts and costs that put DTI around 40%, should give about **94.7%**. The same buyer above 60% DTI gives
about **16.9%**. These match `db/check_mongo.py`.

## Files

```
app/page.tsx                 the form and the results
app/api/counties/route.ts    state and county lists from MongoDB
app/api/estimate/route.ts    approval chance + lender list from MongoDB
app/approval.ts              the model formula (DTI/LTV ranges and the logistic regression score)
app/states.ts                state codes -> names for the dropdown
app/layout.tsx, globals.css  page title, fonts and styling
```
