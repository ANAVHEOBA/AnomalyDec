import json
import time
import pandas as pd
import duckdb
from kafka import KafkaProducer

# Configuration
CSV_PATH = '../data/transactions.csv'
DB_PATH = '../data/transactions.db'
TOPIC = 'transactions-raw'
BOOTSTRAP_SERVERS = ['localhost:9092']

# Setup
db = duckdb.connect(DB_PATH)
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Initialize DuckDB table from CSV schema
print("Initializing database...")
db.execute(f"CREATE TABLE IF NOT EXISTS transactions AS SELECT * FROM read_csv_auto('{CSV_PATH}') LIMIT 0")
# Add a timestamp column for our streaming simulation if it doesn't exist
try:
    db.execute("ALTER TABLE transactions ADD COLUMN ingested_at DOUBLE")
except:
    pass

def stream_data():
    print(f"Loading data from {CSV_PATH}...")
    df = pd.read_csv(CSV_PATH)
    total_rows = len(df)
    print(f"Starting replay of {total_rows} transactions...")

    for index, row in df.iterrows():
        tx = row.to_dict()
        tx['ingested_at'] = time.time()
        
        # 1. Store in DuckDB
        # Mapping dict to SQL insert (simplified for this schema)
        columns = ', '.join(tx.keys())
        placeholders = ', '.join(['?' for _ in tx])
        db.execute(f"INSERT INTO transactions ({columns}) VALUES ({placeholders})", list(tx.values()))
        
        # 2. Stream to Redpanda
        producer.send(TOPIC, tx)
        
        if index % 100 == 0:
            print(f"Processed {index}/{total_rows} transactions...")
        
        # time.sleep(0.01)  # Stress test: removed sleep

if __name__ == "__main__":
    try:
        stream_data()
    except KeyboardInterrupt:
        print("Replay stopped.")
    finally:
        db.close()
