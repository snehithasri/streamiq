import json
import os
import pandas as pd
import snowflake.connector
from kafka import KafkaConsumer
from dotenv import load_dotenv
from pathlib import Path

load_dotenv(dotenv_path=Path(__file__).parent.parent / ".env")

# --- Snowflake Setup ---
conn = snowflake.connector.connect(
    user=os.getenv("SNOWFLAKE_USER"),
    password=os.getenv("SNOWFLAKE_PASSWORD"),
    account=os.getenv("SNOWFLAKE_ACCOUNT"),
    warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
    database=os.getenv("SNOWFLAKE_DATABASE"),
    schema=os.getenv("SNOWFLAKE_SCHEMA")
)
cursor = conn.cursor()

# --- Kafka Consumer Setup ---
consumer = KafkaConsumer(
    'healthcare-claims',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',
    group_id='streamiq-consumer-group'
)

def process_batch(batch):
    """Process a batch of claims with pandas."""
    df = pd.DataFrame(batch)

    # Flag high-value claims
    df['risk_flag'] = pd.cut(
        df['claim_amount'],
        bins=[0, 5000, 10000, float('inf')],
        labels=['LOW', 'MEDIUM', 'HIGH']
    ).astype(str)

    # Flag duplicates
    df['duplicate_flag'] = df['is_duplicate'].apply(
        lambda x: 'DUPLICATE' if x else 'OK'
    )

    return df

def insert_to_snowflake(df):
    """Insert processed dataframe into Snowflake."""
    for _, row in df.iterrows():
        cursor.execute("""
            INSERT INTO claims_stream (
                claim_id, patient_id, provider_id, insurer,
                procedure_code, diagnosis_code, claim_amount,
                submitted_at, status, is_duplicate, risk_flag, duplicate_flag
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (
            row['claim_id'], row['patient_id'], row['provider_id'], row['insurer'],
            row['procedure_code'], row['diagnosis_code'], row['claim_amount'],
            row['submitted_at'], row['status'], row['is_duplicate'],
            row['risk_flag'], row['duplicate_flag']
        ))
    conn.commit()

def run():
    print("👂 StreamIQ Consumer listening on Kafka topic: healthcare-claims")
    batch = []
    for message in consumer:
        claim = message.value
        batch.append(claim)
        print(f"  📥 Received: {claim['claim_id']} | ${claim['claim_amount']} | {claim['status']}")

        if len(batch) >= 10:
            print(f"  ⚡ Processing batch of {len(batch)} claims...")
            df = process_batch(batch)
            insert_to_snowflake(df)
            print(f"  ❄️  Loaded {len(df)} claims into Snowflake\n")
            batch = []

if __name__ == "__main__":
    run()