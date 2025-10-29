import { Kafka } from "kafkajs";
import { connect, db } from "./mongo.js";
import dotenv from "dotenv";
dotenv.config();

const BROKERS = (process.env.KAFKA_BROKERS || "localhost:9092").split(",");
const TOPIC = process.env.KAFKA_TOPIC || "users.changed";

const kafka = new Kafka({ clientId: "read-service", brokers: BROKERS });
const consumer = kafka.consumer({ groupId: "read-service-group" });

let usersCollection;

async function startConsumer() {
  await connect();
  const database = db();
  usersCollection = database.collection("users");

  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

  console.log("Read-service consumer subscribed to", TOPIC);

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        const raw = message.value.toString();
        const evt = JSON.parse(raw);
        console.log("consumed event", evt.op, evt.entity, evt.data?.id);

        if (evt.entity === "user") {
          if (evt.op === "create") {
            await usersCollection.updateOne(
              { id: evt.data.id },
              { $set: evt.data },
              { upsert: true }
            );
          } else if (evt.op === "update") {
            await usersCollection.updateOne(
              { id: evt.data.id },
              { $set: evt.data },
              { upsert: true }
            );
          } else if (evt.op === "delete") {
            await usersCollection.deleteOne({ id: evt.data.id });
          }
        }
      } catch (err) {
        console.error("Error processing message", err);
      }
    },
  });
}

export { startConsumer };
