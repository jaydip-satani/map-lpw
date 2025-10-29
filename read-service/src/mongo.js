import { MongoClient } from "mongodb";
import dotenv from "dotenv";

dotenv.config();
const MONGO_URI = process.env.MONGO_URI || "mongodb://localhost:27017";
const client = new MongoClient(MONGO_URI);

async function connect() {
  if (!client.isConnected?.()) {
    await client.connect();
  }
  return client;
}

function db(name = "read_db") {
  return client.db(name);
}

export { connect, db, client };
