# 🛡️ "Rusty" Anomaly Detector (Streaming)

A high-performance, low-latency fraud detection system built with a modular monolithic architecture. This system demonstrates the "Speed Layer" of a modern data architecture, combining Rust's performance with Python's data ecosystem.

## 📊 Data Source
The system uses the **Credit Card Fraud Detection** dataset (originally from Kaggle/ULB). It contains real transactions made by European cardholders in September 2013.
- **Transactions**: 284,807
- **Features**: 28 PCA-transformed features (V1-V28), Time, and Amount.
- **Target**: `Class` (1 for Fraud, 0 for Legitimate).

## 🐍 Role of Python
Python is used for the **Ingestion** and **Visualization** layers, where developer productivity and library support are paramount:
- **`ingestor/`**:
    - **Replay Engine**: Uses `Pandas` to read the CSV dataset and simulate a live stream.
    - **Persistence**: Uses `DuckDB` to store every incoming transaction for historical analysis.
    - **Producer**: Uses `kafka-python` to stream transactions into Redpanda at high frequency.
- **`dashboard/`**:
    - **Web UI**: Built with `Streamlit` for a real-time reactive interface.
    - **Analytics**: Uses `Plotly` and `Pandas` to visualize detection latency and fraud trends.

## 🦀 Role of Rust
Rust is used for the **Detection** layer (The "Speed Layer"), where every microsecond matters:
- **`detector/`**:
    - **Stream Processing**: Uses `rdkafka` (based on `librdkafka`) for high-throughput, low-latency consumption from the raw stream.
    - **Anomaly Detection**: Implements a **Bloom Filter** using `fastbloom` for O(1) membership checks, allowing the system to identify potential fraud without querying a slow database.
    - **Concurrency**: Built on the `Tokio` runtime for non-blocking asynchronous I/O.

## 🚀 Performance Benchmarks
- **Detection Latency**: `< 1μs` (Sub-microsecond performance achieved via Rust).
- **Architecture**: Modular Monolith for clean separation of concerns.

## 🛠️ Usage

### 1. Infrastructure
```bash
podman run -d --name redpanda -p 9092:9092 docker.io/redpandadata/redpanda:latest
```

### 2. Ingestor (Python)
```bash
cd ingestor && pip install -r requirements.txt && python3 producer.py
```

### 3. Detector (Rust)
```bash
cd detector && cargo run
```

### 4. Dashboard (Python)
```bash
cd dashboard && pip install -r requirements.txt && streamlit run app.py
```
