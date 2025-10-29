import dotenv from "dotenv";
import { connect, db } from "./mongo.js";
import { startProducer, produce } from "./kafkaProducer.js";

dotenv.config();

const TOPIC = process.env.KAFKA_TOPIC || "users.changed";

async function start() {
  await connect();
  const database = db("write_db");
  const collection = database.collection("users");

  await startProducer();

  console.log("CDC worker: watching write_db.users change stream");

  const changeStream = collection.watch([], { fullDocument: "updateLookup" });

  try {
    for await (const change of changeStream) {
      try {
        // Map MongoDB change events to a lightweight CDC event
        let evt = null;
        switch (change.operationType) {
          case "insert":
            evt = {
              op: "create",
              entity: "user",
              data: change.fullDocument,
              ts: new Date().toISOString(),
            };
            break;
          case "update":
            evt = {
              op: "update",
              entity: "user",
              data: change.fullDocument,
              ts: new Date().toISOString(),
            };
            break;
          case "replace":
            evt = {
              op: "replace",
              entity: "user",
              data: change.fullDocument,
              ts: new Date().toISOString(),
            };
            break;
          case "delete":
            // For delete we may only have documentKey
            evt = {
              op: "delete",
              entity: "user",
              data: change.documentKey || {},
              ts: new Date().toISOString(),
            };
            break;
          default:
            console.log(
              "CDC worker: unsupported change.operationType",
              change.operationType
            );
            break;
        }

        if (evt) {
          await produce(TOPIC, evt);
          console.log(
            "CDC worker: published event",
            evt.op,
            evt.data?.id ?? evt.data?._id
          );
        }
      } catch (err) {
        console.error("CDC worker: error processing change", err);
      }
    }
  } catch (err) {
    console.error("CDC worker: changeStream failed", err);
    process.exit(1);
  }
}

start().catch((err) => {
  console.error("CDC worker startup error", err);
  process.exit(1);
});
