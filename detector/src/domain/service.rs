use std::time::Instant;
use futures::StreamExt;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::Duration;

use crate::domain::checker::FraudChecker;
use crate::models::{Transaction, FraudAlert};

pub struct DetectorService {
    consumer: StreamConsumer,
    producer: FutureProducer,
    checker: FraudChecker,
    input_topic: String,
    output_topic: String,
}

impl DetectorService {
    pub fn new(
        consumer: StreamConsumer,
        producer: FutureProducer,
        input_topic: String,
        output_topic: String,
    ) -> Self {
        Self {
            consumer,
            producer,
            checker: FraudChecker::new(),
            input_topic,
            output_topic,
        }
    }

    pub async fn run(&self) {
        self.consumer
            .subscribe(&[&self.input_topic])
            .expect("Can't subscribe to topic");

        println!("🚀 Detector Service started. Monitoring {}...", self.input_topic);

        let mut stream = self.consumer.stream();

        while let Some(message) = stream.next().await {
            match message {
                Ok(msg) => self.process_message(msg).await,
                Err(e) => eprintln!("Kafka error: {}", e),
            }
        }
    }

    async fn process_message(&self, msg: rdkafka::message::BorrowedMessage<'_>) {
        let payload = msg.payload_view::<str>().and_then(|res| res.ok()).unwrap_or("");
        
        // Debug: Log every message received
        // println!("Received message: offset {}", msg.offset());

        match serde_json::from_str::<Transaction>(payload) {
            Ok(tx) => {
                let start = Instant::now();

                if self.checker.is_fraudulent(&tx) {
                    let latency = start.elapsed().as_micros();
                    println!("⚠️ FRAUD: Amount {} | Latency {}μs", tx.amount, latency);

                    self.send_alert(tx, latency as u128).await;
                }
            }
            Err(e) => {
                eprintln!("Failed to deserialize transaction: {}. Payload: {}", e, payload);
            }
        }
    }

    async fn send_alert(&self, tx: Transaction, latency: u128) {
        let alert = FraudAlert {
            transaction: tx,
            latency_us: latency,
        };

        if let Ok(payload) = serde_json::to_string(&alert) {
            let record = FutureRecord::to(&self.output_topic)
                .payload(&payload)
                .key("fraud");

            let _ = self.producer.send(record, Duration::from_secs(0)).await;
        }
    }
}
