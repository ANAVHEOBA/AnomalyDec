import streamlit as st
import pandas as pd
import json
import duckdb
from kafka import KafkaConsumer
import plotly.express as px
from datetime import datetime

st.set_page_config(page_title="Rusty Anomaly Dashboard", layout="wide")

st.title("🛡️ Rusty Anomaly Detector - Real-Time Dashboard")

# --- Sidebar / Stats ---
st.sidebar.header("System Status")
status_placeholder = st.sidebar.empty()
total_alerts_placeholder = st.sidebar.empty()

# --- Connection ---
DB_PATH = 'data/transactions.db'
TOPIC = 'fraud-alerts'

def get_db_stats():
    conn = duckdb.connect(DB_PATH, read_only=True)
    res = conn.execute("SELECT count(*), count(CASE WHEN Class > 0.5 THEN 1 END) FROM transactions").fetchone()
    conn.close()
    return res

# --- Main Layout ---
col1, col2 = st.columns([1, 1])

with col1:
    st.subheader("Live Fraud Alerts")
    alert_table = st.empty()

with col2:
    st.subheader("Detection Latency (μs)")
    chart_placeholder = st.empty()

# --- Kafka Consumer Logic ---
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

if 'alerts' not in st.session_state:
    st.session_state.alerts = []

# --- Real-time Update Loop ---
for message in consumer:
    raw_alert = message.value
    
    # Flatten the alert for easier processing in Pandas
    alert = {
        'received_at': datetime.now().strftime("%H:%M:%S"),
        'latency_us': raw_alert.get('latency_us', 0),
        'amount': raw_alert.get('transaction', {}).get('Amount', 0),
        'time': raw_alert.get('transaction', {}).get('Time', 0)
    }
    
    st.session_state.alerts.insert(0, alert)
    
    # Keep only last 50 for display
    if len(st.session_state.alerts) > 50:
        st.session_state.alerts.pop()

    # Update UI
    df = pd.DataFrame(st.session_state.alerts)
    
    # 1. Update Table
    if not df.empty:
        alert_table.table(df[['received_at', 'latency_us', 'amount']].head(10))
    
    # 2. Update Latency Chart
    if not df.empty:
        fig = px.line(df, x='received_at', y='latency_us', 
                     title="Real-time Detection Speed",
                     labels={'latency_us': 'Latency (μs)', 'received_at': 'Time'})
        chart_placeholder.plotly_chart(fig, use_container_width=True)

    # 3. Update Sidebar Stats
    total_tx, fraud_tx = get_db_stats()
    status_placeholder.success("Infrastructure: Running")
    total_alerts_placeholder.metric("Fraud Detected", len(st.session_state.alerts), delta=f"{fraud_tx} total")
