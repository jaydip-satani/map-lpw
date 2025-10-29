import { Kafka } from "kafkajs";
import { Partitioners } from "kafkajs";
import dotenv from "dotenv";

dotenv.config();

const BROKERS = (process.env.KAFKA_BROKERS || "localhost:9092").split(",");
const kafka = new Kafka({
  clientId: "cdc-worker",
  brokers: BROKERS,
});

// Use legacy partitioner to retain previous partitioning behavior and silence KafkaJS v2 warning
const producer = kafka.producer({
  createPartitioner: Partitioners.LegacyPartitioner,
});

// Ensure topic exists and start producer
async function startProducer(
  topic = process.env.KAFKA_TOPIC || "users.changed"
) {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const created = await admin.createTopics({
      topics: [{ topic, numPartitions: 1, replicationFactor: 1 }],
      waitForLeaders: true,
    });
    if (created) console.log("Kafka topic created:", topic);
    else
      console.log("Kafka topic already exists or creation not needed:", topic);
  } catch (err) {
    console.warn("Topic creation warning (may already exist):", err.message);
  } finally {
    await admin.disconnect();
  }

  await producer.connect();
}

async function produce(topic, message) {
  await producer.send({
    topic,
    messages: [{ value: JSON.stringify(message) }],
  });
}

export { startProducer, produce };
