const express = require("express");
const { Kafka } = require("kafkajs");
const cors = require("cors");

const app = express();
app.use(cors());

const kafka = new Kafka({
  clientId: "rsi-proxy",
  brokers: ["localhost:9092"],
});

const tradeConsumer = kafka.consumer({ groupId: "trade-consumer-group" });
const rsiConsumer = kafka.consumer({ groupId: "rsi-consumer-group" });

// Store history per token
const history = {}; // { token: { price: [...], rsi: [...] } }
const MAX_POINTS = 200; // keep last 200 data points

function pushData(arr, data) {
  arr.push(data);
  if (arr.length > MAX_POINTS) arr.shift(); // remove oldest
}

const runConsumers = async () => {
  await tradeConsumer.connect();
  await tradeConsumer.subscribe({ topic: "trade-data", fromBeginning: false });

  tradeConsumer.run({
    eachMessage: async ({ message }) => {
      try {
        const data = JSON.parse(message.value.toString());
        const token = data.token_address;
        if (!history[token]) history[token] = { price: [], rsi: [] };

        pushData(history[token].price, {
          value: data.price_in_sol,
          timestamp: data.block_time,
        });
      } catch (err) {
        console.error("Trade parse error:", err);
      }
    },
  });

  await rsiConsumer.connect();
  await rsiConsumer.subscribe({ topic: "rsi-data", fromBeginning: false });

  rsiConsumer.run({
    eachMessage: async ({ message }) => {
      try {
        const data = JSON.parse(message.value.toString());
        const token = data.token;
        if (!history[token]) history[token] = { price: [], rsi: [] };

        pushData(history[token].rsi, {
          value: data.rsi,
          timestamp: data.timestamp,
        });
      } catch (err) {
        console.error("RSI parse error:", err);
      }
    },
  });
};

runConsumers().catch(console.error);

// Latest snapshot (like before)
app.get("/latest", (req, res) => {
  const latest = {};
  for (const token in history) {
    latest[token] = {
      latestPrice: history[token].price.at(-1)?.value,
      latestRSI: history[token].rsi.at(-1)?.value,
    };
  }
  res.json(latest);
});

// Historical series for charting
app.get("/history/:token", (req, res) => {
  const token = req.params.token;
  if (!history[token]) return res.status(404).json({ error: "No data for token" });
  res.json(history[token]); // { price: [...], rsi: [...] }
});

// All tokens
app.get("/tokens", (req, res) => {
  res.json(Object.keys(history));
});

const PORT = 5000;
app.listen(PORT, () => console.log(`RSI proxy running on port ${PORT}`));
