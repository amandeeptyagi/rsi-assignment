// consumer_test.js
import { Kafka } from "kafkajs";

const kafka = new Kafka({ clientId: "pump-consumer", brokers: ["localhost:9092"] });
const consumer = kafka.consumer({ groupId: "pump-test-group-" + Date.now() });

async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic: "rsi-data", fromBeginning: true });
  console.log("Consumer subscribed. Printing first 10 messages then exiting...");
  let seen = 0;
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      console.log("MSG:", message.key?.toString?.(), message.value?.toString?.());
      seen++;
      if (seen >= 200) {
        await consumer.disconnect();
        process.exit(0);
      }
    }
  });
}

run().catch(err => {
  console.error(err);
  process.exit(1);
});
