use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Transaction {
    #[serde(rename = "Time")]
    pub time: f64,
    #[serde(rename = "Amount")]
    pub amount: f64,
    #[serde(rename = "Class")]
    pub class: f64,
    #[serde(flatten)]
    pub other_fields: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Serialize)]
pub struct FraudAlert {
    pub transaction: Transaction,
    pub latency_us: u128,
}
