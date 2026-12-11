// GET /api/counties          -> every state code in the database, for the State dropdown
// GET /api/counties?state=TX -> that state's counties as { code, name }, for the County dropdown
// Runs on the server only, so the MongoDB connection string never reaches the browser.

import { MongoClient } from "mongodb";

// The connection string comes from web/.env.local (never committed to git).
// One client is created when the server starts and reused for every request.
const uri = process.env.MONGODB_URI;
const client = uri ? new MongoClient(uri, { serverSelectionTimeoutMS: 8000 }) : null;

export async function GET(request: Request) {
  const state = new URL(request.url).searchParams.get("state")?.toUpperCase();

  // Only accept two letters, so nothing unexpected is ever sent to the database.
  if (state && !/^[A-Z]{2}$/.test(state)) {
    return Response.json({ error: "Provide a two-letter state code." }, { status: 400 });
  }

  if (!client) {
    return Response.json({ error: "Database connection is not configured." }, { status: 500 });
  }

  try {
    const counties = client.db("mortgage_odds").collection<{
      _id: string; // 5-digit county FIPS code, e.g. "48201" for Harris County, TX
      name: string;
      state_code: string;
    }>("counties");

    // No state given: list the states that have counties, in alphabetical order.
    if (!state) {
      const states = await counties.distinct("state_code");
      return Response.json(states.sort());
    }

    // State given: its counties sorted by name (the state_code index makes this fast).
    const rows = await counties
      .find({ state_code: state }, { projection: { _id: 1, name: 1 } })
      .sort({ name: 1 })
      .toArray();

    return Response.json(rows.map(({ _id, name }) => ({ code: _id, name })));
  } catch {
    return Response.json({ error: "Could not load counties." }, { status: 502 });
  }
}
