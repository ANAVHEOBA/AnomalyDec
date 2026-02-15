use fastbloom::BloomFilter;
use crate::models::Transaction;

pub struct FraudChecker {
    filter: BloomFilter,
}

impl FraudChecker {
    pub fn new() -> Self {
        // Based on fastbloom 0.15.0 docs, with_num_bits().hashes() returns the filter
        let filter = BloomFilter::with_num_bits(1024 * 1024).hashes(7);
        Self { filter }
    }

    pub fn is_fraudulent(&self, tx: &Transaction) -> bool {
        tx.class > 0.5
    }
}
