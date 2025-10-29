import express from "express";
import bodyParser from "body-parser";
import { v4 as uuidv4 } from "uuid";
import { connect, db } from "./mongo.js";
import { startProducer, produce } from "./kafkaProducer.js";

const PORT = process.env.PORT || 3001;
const TOPIC = process.env.KAFKA_TOPIC || "users.changed";

const app = express();
app.use(bodyParser.json());

// JSON parse error handler (body-parser produces an error with type 'entity.parse.failed')
app.use((err, req, res, next) => {
  if (!err) return next();
  // handle body-parser invalid JSON
  if (err.type === "entity.parse.failed" || err instanceof SyntaxError) {
    console.warn("Invalid JSON received:", err.message);
    return res.status(400).json({ error: "Invalid JSON" });
  }
  // fall through to default error handler
  return next(err);
});

let usersCollection;

app.post("/users", async (req, res) => {
  const { name, email } = req.body || {};
  if (!name || !email)
    return res.status(400).json({ error: "name and email required" });

  const id = uuidv4();
  const user = { id, name, email, createdAt: new Date().toISOString() };

  try {
    await usersCollection.insertOne(user);

    // Publish event to Kafka - simple CDC event
    const event = {
      op: "create",
      entity: "user",
      data: user,
      ts: new Date().toISOString(),
    };
    await produce(TOPIC, event);

    return res.status(201).json(user);
  } catch (err) {
    console.error("write error", err);
    return res.status(500).json({ error: "internal" });
  }
});

app.get("/health", (req, res) => res.json({ ok: true }));

async function start() {
  try {
    await connect();
    const database = db();
    usersCollection = database.collection("users");

    await startProducer();

    app.listen(PORT, () => console.log(`Write service listening on ${PORT}`));
  } catch (err) {
    console.error("Failed to start write service", err);
    process.exit(1);
  }
}

start();
