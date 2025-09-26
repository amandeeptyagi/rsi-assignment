use std::{collections::{HashMap, VecDeque}, sync::Arc, time::Duration};
use tokio::sync::Mutex;
use rdkafka::{
    ClientConfig,
    consumer::{StreamConsumer, Consumer, CommitMode},
    producer::{FutureProducer, FutureRecord},
    message::Message,
    util::Timeout,
};
use serde::{Deserialize, Serialize};
use futures::StreamExt;
use log::{info, warn, error};
use anyhow::Result;
// use chrono::Utc;
use chrono::{TimeZone, Utc};


const RSI_PERIOD: usize = 14;

#[derive(Debug, Deserialize)]
struct Trade {
    token_address: String,
    price_in_sol: f64,
    block_time: Option<u64>,
}

#[derive(Debug, Serialize)]
struct RsiMessage {
    token: String,
    rsi: f64,
    timestamp: String,
    period: usize,
}

struct TokenState {
    prev_price: Option<f64>,
    deltas: VecDeque<f64>, // used only for initial window
    avg_gain: Option<f64>,
    avg_loss: Option<f64>,
}

impl TokenState {
    fn new() -> Self {
        Self {
            prev_price: None,
            deltas: VecDeque::with_capacity(RSI_PERIOD),
            avg_gain: None,
            avg_loss: None,
        }
    }

    fn update(&mut self, price: f64) -> Option<f64> {
        match self.prev_price {
            None => {
                self.prev_price = Some(price);
                None
            }
            Some(prev) => {
                let delta = price - prev;
                if self.avg_gain.is_none() {
                    if self.deltas.len() == RSI_PERIOD {
                        self.deltas.pop_front();
                    }
                    self.deltas.push_back(delta);
                    self.prev_price = Some(price);
                    if self.deltas.len() < RSI_PERIOD {
                        return None;
                    }
                    let mut sum_gain = 0.0;
                    let mut sum_loss = 0.0;
                    for d in &self.deltas {
                        if *d > 0.0 { sum_gain += *d } else { sum_loss += -*d }
                    }
                    self.avg_gain = Some(sum_gain / RSI_PERIOD as f64);
                    self.avg_loss = Some(sum_loss / RSI_PERIOD as f64);
                    self.deltas.clear();
                    return Some(compute_rsi(self.avg_gain.unwrap(), self.avg_loss.unwrap()));
                } else {
                    let gain = if delta > 0.0 { delta } else { 0.0 };
                    let loss = if delta < 0.0 { -delta } else { 0.0 };
                    let prev_avg_gain = self.avg_gain.unwrap();
                    let prev_avg_loss = self.avg_loss.unwrap();
                    let new_avg_gain = (prev_avg_gain * (RSI_PERIOD as f64 - 1.0) + gain) / RSI_PERIOD as f64;
                    let new_avg_loss = (prev_avg_loss * (RSI_PERIOD as f64 - 1.0) + loss) / RSI_PERIOD as f64;
                    self.avg_gain = Some(new_avg_gain);
                    self.avg_loss = Some(new_avg_loss);
                    self.prev_price = Some(price);
                    return Some(compute_rsi(new_avg_gain, new_avg_loss));
                }
            }
        }
    }
}

fn compute_rsi(avg_gain: f64, avg_loss: f64) -> f64 {
    if avg_loss == 0.0 {
        if avg_gain == 0.0 { 50.0 } else { 100.0 }
    } else {
        let rs = avg_gain / avg_loss;
        100.0 - (100.0 / (1.0 + rs))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let brokers = std::env::var("BROKERS").unwrap_or_else(|_| "localhost:9092".to_string());
    let group_id = std::env::var("GROUP_ID").unwrap_or_else(|_| "rsi-service-group".to_string());
    info!("RSI service starting. brokers={} group={}", brokers, group_id);

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("group.id", &group_id)
        .set("enable.partition.eof", "false")
        .set("session.timeout.ms", "6000")
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .create()?;
    consumer.subscribe(&["trade-data"])?;

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()?;

    let state: Arc<Mutex<HashMap<String, TokenState>>> = Arc::new(Mutex::new(HashMap::new()));
    let mut message_stream = consumer.stream();

    info!("Subscribed to topic 'trade-data'. Waiting for messages...");
    while let Some(msg_result) = message_stream.next().await {
        match msg_result {
            Ok(msg) => {
                if let Some(Ok(payload)) = msg.payload_view::<str>() {
                    match serde_json::from_str::<Trade>(payload) {
                        Ok(trade) => {
                            let maybe_rsi = {
                                let mut guard = state.lock().await;
                                let ts = guard.entry(trade.token_address.clone()).or_insert_with(TokenState::new);
                                ts.update(trade.price_in_sol)
                            };

                           if let Some(rsi) = maybe_rsi {
   // Convert block_time (integer seconds) to RFC3339 string safely
let timestamp_str = trade.block_time
    .map(|ts| Utc.timestamp_opt(ts as i64, 0).single() // single() returns Option<DateTime<Utc>>
        .unwrap_or_else(|| Utc::now())                // fallback if conversion fails
        .to_rfc3339())
    .unwrap_or_else(|| Utc::now().to_rfc3339());

    let rsi_msg = RsiMessage {
        token: trade.token_address.clone(),
        rsi,
        timestamp: timestamp_str,
        period: RSI_PERIOD,
    };

    let payload = serde_json::to_string(&rsi_msg)?;
    let produce_result = producer.send(
        FutureRecord::to("rsi-data").payload(&payload).key(&trade.token_address),
        Timeout::After(Duration::from_secs(0)),
    ).await;

    match produce_result {
        Ok(delivery) => {
            info!("Produced RSI {} for {} -> {:?}", rsi, rsi_msg.token, delivery);
            if let Err(e) = consumer.commit_message(&msg, CommitMode::Async) {
                warn!("Failed commit offset: {:?}", e);
            }
        }
        Err((e, _)) => {
            error!("Failed to produce RSI message: {:?}", e);
        }
    }

                            } else {
                                if let Err(e) = consumer.commit_message(&msg, CommitMode::Async) {
                                    warn!("Failed commit (no RSI yet): {:?}", e);
                                }
                            }
                        }
                        Err(e) => {
                            error!("Bad trade JSON: {} payload={}", e, payload);
                            if let Err(e) = consumer.commit_message(&msg, CommitMode::Async) {
                                warn!("Failed commit bad message: {:?}", e);
                            }
                        }
                    }
                } else {
                    warn!("Empty payload or UTF-8 decode error; committing");
                    if let Err(e) = consumer.commit_message(&msg, CommitMode::Async) {
                        warn!("Failed commit empty payload: {:?}", e);
                    }
                }
            }
            Err(e) => {
                error!("Kafka error while consuming: {:?}", e);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }

    Ok(())
}
