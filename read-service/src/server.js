import express from "express";
import bodyParser from "body-parser";
import { connect, db } from "./mongo.js";
import { startConsumer } from "./consumer.js";

const PORT = process.env.PORT || 3002;

const app = express();
app.use(bodyParser.json());

let usersCollection;

app.get("/users", async (req, res) => {
  const users = await usersCollection.find({}).toArray();
  res.json(users);
});

app.get("/users/:id", async (req, res) => {
  const id = req.params.id;
  const user = await usersCollection.findOne({ id });
  if (!user) return res.status(404).json({ error: "not found" });
  res.json(user);
});

app.get("/health", (req, res) => res.json({ ok: true }));

async function start() {
  try {
    await startConsumer();
    const database = db();
    usersCollection = database.collection("users");

    app.listen(PORT, () => console.log(`Read service listening on ${PORT}`));
  } catch (err) {
    console.error("Failed to start read service", err);
    process.exit(1);
  }
}

start();
