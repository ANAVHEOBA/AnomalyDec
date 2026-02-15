mod models;
mod infra;
mod domain;

use std::time::Instant;
use crate::infra::kafka::{create_consumer, create_producer};
use crate::domain::service::DetectorService;

#[tokio::main]
async fn main() {
    let bootstrap_servers = "localhost:9092";
    let input_topic = "transactions-raw".to_string();
    let output_topic = "fraud-alerts".to_string();

    // Infrastructure setup
    let consumer = create_consumer(bootstrap_servers, &format!("detector-group-{}", Instant::now().elapsed().as_secs()));
    let producer = create_producer(bootstrap_servers);

    // Domain service initialization
    let service = DetectorService::new(
        consumer,
        producer,
        input_topic,
        output_topic,
    );

    // Execute service logic
    service.run().await;
}
