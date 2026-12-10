import { MongoClient } from "mongodb";

const uri = process.env.MONGODB_URI;
const client = uri
  ? new MongoClient(uri, { serverSelectionTimeoutMS: 8000 })
  : null;

export async function GET(request: Request) {
  const state = new URL(request.url).searchParams.get("state")?.toUpperCase();

  if (state && !/^[A-Z]{2}$/.test(state)) {
    return Response.json({ error: "Provide a two-letter state code." }, { status: 400 });
  }

  if (!client) {
    return Response.json({ error: "Database connection is not configured." }, { status: 500 });
  }

  try {
    if (!state) {
    const states = await client
        .db("mortgage_odds")
        .collection("counties")
        .distinct<string>("state_code");

    return Response.json(states.sort());
    }
    const counties = await client
      .db("mortgage_odds")
      .collection<{ _id: string; name: string; state_code: string }>("counties")
      .find({ state_code: state }, { projection: { _id: 1, name: 1 } })
      .sort({ name: 1 })
      .toArray();

    return Response.json(
      counties.map(({ _id, name }) => ({ code: _id, name })),
    );
  } catch {
    return Response.json({ error: "Could not load counties." }, { status: 502 });
  }
}