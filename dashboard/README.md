# ⚡ StreamIQ — Real-Time Healthcare Claims Pipeline

A real-time streaming data pipeline that ingests, processes, and visualizes
healthcare insurance claims at scale.

## 🏗️ ArchitectureSimulated Claims → Kafka → PySpark → Snowflake → Live Dashboard

## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| Message Queue | Apache Kafka |
| Stream Processing | PySpark |
| Storage | Snowflake |
| Dashboard | Streamlit |
| Containerization | Docker |

## 📁 Project Structure
streamiq/
├── producer/
│   └── claims_producer.py     # Generates fake claims, sends to Kafka
├── consumer/
│   └── claims_consumer.py     # Reads from Kafka, processes with PySpark
├── snowflake/
│   └── loader.py              # Creates Snowflake table
├── dashboard/
│   └── app.py                 # Live Streamlit dashboard
├── docker-compose.yml         # Spins up Kafka + Zookeeper
├── requirements.txt           # Python dependencies
└── .env                       # Snowflake credentials (not committed)

## 🚀 How to Run

### 1. Start Kafka + Zookeeper
```bash
docker-compose up -d
```

### 2. Install dependencies
```bash
pip install -r requirements.txt
```

### 3. Set up Snowflake table
```bash
python snowflake/loader.py
```

### 4. Start the producer (new terminal)
```bash
python producer/claims_producer.py
```

### 5. Start the consumer (new terminal)
```bash
python consumer/claims_consumer.py
```

### 6. Launch the dashboard (new terminal)
```bash
streamlit run dashboard/app.py
```

## 📊 Dashboard Features

- Live KPIs — total claims, total value, duplicates flagged, high-risk count
- Claims by insurer breakdown
- Risk flag distribution (LOW / MEDIUM / HIGH)
- Auto-refreshing live feed table every 5 seconds

## 🔗 Related Projects

- [PulseCheck](https://github.com/snehithasri/pulsecheck) — Batch data quality
monitoring pipeline (CDC API → Snowflake → dbt → Airflow)
