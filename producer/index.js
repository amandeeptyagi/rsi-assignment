import fs from "fs";
import path from "path";
import csv from "csv-parser";
import { Kafka } from "kafkajs";

const BROKERS = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(",") : ["localhost:9092"];
const TOPIC = process.env.TRADE_TOPIC || "trade-data";
// Delay between messages in ms (set to 0 to push as fast as possible)
const SEND_DELAY_MS = Number(process.env.SEND_DELAY_MS || 4);

// Path to CSV (look in producer folder first, else parent)
const csvCandidates = [
  path.resolve(process.cwd(), "trades_data.csv"),
  path.resolve(process.cwd(), "..", "trades_data.csv"),
];
const csvPath = csvCandidates.find(p => fs.existsSync(p));
if (!csvPath) {
  console.error("ERROR: trades_data.csv not found. Place it in producer/ or project root.");
  process.exit(1);
}

const kafka = new Kafka({ clientId: "pump-producer", brokers: BROKERS });
const producer = kafka.producer();

// Helper: convert numeric-like fields to numbers when possible
function normalizeRow(row) {
  const numericFields = [
    "block_time","block_num","amount_in_sol","amount_in_token",
    "change_in_sol","change_in_tokens","price_in_sol",
    "virtual_sol_reserves","virtual_token_reserves",
    "real_sol_reserves","real_token_reserves","fee_basis_points",
    "fee_amount","creator_fee_basis_points","creator_fee_amount","ingested_at"
  ];
  const out = {};
  for (const k of Object.keys(row)) {
    let v = row[k];
    if (v === "") { out[k] = null; continue; }
    // Trim whitespace
    v = v.trim();
    if (numericFields.includes(k)) {
      // Try parseFloat for scientific notation too
      const n = Number(v);
      out[k] = Number.isFinite(n) ? n : v;
    } else if (v === "TRUE" || v === "True" || v === "true") {
      out[k] = true;
    } else if (v === "FALSE" || v === "False" || v === "false") {
      out[k] = false;
    } else {
      out[k] = v;
    }
  }
  return out;
}

async function run() {
  await producer.connect();
  console.log(`Producer connected to ${BROKERS.join(", ")}. CSV: ${csvPath}`);
  let count = 0;
  const rows = [];

  // Read CSV fully first (so we can control send order + delay)
  await new Promise((resolve, reject) => {
    fs.createReadStream(csvPath)
      .pipe(csv())
      .on("data", (data) => rows.push(data))
      .on("end", resolve)
      .on("error", reject);
  });

  console.log(`CSV loaded: ${rows.length} rows. Starting to publish to topic "${TOPIC}".`);
  for (const row of rows) {
    const normalized = normalizeRow(row);

    // The message we send: full normalized trade object
    const messageValue = JSON.stringify(normalized);

    try {
      // Send with key = token_address (so same token maps together)
      await producer.send({
        topic: TOPIC,
        messages: [
          {
            key: normalized.token_address || normalized.symbol || null,
            value: messageValue,
          },
        ],
      });
      count++;
      if (count % 100 === 0) console.log(`Published ${count}/${rows.length} messages...`);
    } catch (err) {
      console.error("Produce error:", err);
    }

    if (SEND_DELAY_MS > 0) {
      await new Promise(res => setTimeout(res, SEND_DELAY_MS));
    }
  }

  console.log(`All done. Published ${count} messages to ${TOPIC}`);
  await producer.disconnect();
  process.exit(0);
}

run().catch(err => {
  console.error("Fatal error:", err);
  process.exit(1);
});
