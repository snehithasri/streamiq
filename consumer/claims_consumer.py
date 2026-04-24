import json
import os
from kafka import KafkaConsumer
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
import snowflake.connector
from dotenv import load_dotenv

load_dotenv()

# --- Spark Setup ---
spark = SparkSession.builder \
    .appName("StreamIQ-ClaimsProcessor") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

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
    """Process a batch of claims with PySpark."""
    df = spark.createDataFrame(batch)

    # Flag high-value claims
    df = df.withColumn(
        "risk_flag",
        when(col("claim_amount") > 10000, "HIGH")
        .when(col("claim_amount") > 5000, "MEDIUM")
        .otherwise("LOW")
    )

    # Flag duplicates
    df = df.withColumn(
        "duplicate_flag",
        when(col("is_duplicate") == True, "DUPLICATE").otherwise("OK")
    )

    return df.collect()

def insert_to_snowflake(rows):
    """Insert processed rows into Snowflake."""
    for row in rows:
        cursor.execute("""
            INSERT INTO claims_stream (
                claim_id, patient_id, provider_id, insurer,
                procedure_code, diagnosis_code, claim_amount,
                submitted_at, status, is_duplicate, risk_flag, duplicate_flag
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (
            row.claim_id, row.patient_id, row.provider_id, row.insurer,
            row.procedure_code, row.diagnosis_code, row.claim_amount,
            row.submitted_at, row.status, row.is_duplicate,
            row.risk_flag, row.duplicate_flag
        ))
    conn.commit()

def run():
    print("👂 StreamIQ Consumer listening on Kafka topic: healthcare-claims")
    batch = []
    for message in consumer:
        claim = message.value
        batch.append(claim)
        print(f"  📥 Received: {claim['claim_id']} | ${claim['claim_amount']} | {claim['status']}")

        if len(batch) >= 10:  # Process in batches of 10
            print(f"  ⚡ Processing batch of {len(batch)} claims with PySpark...")
            processed = process_batch(batch)
            insert_to_snowflake(processed)
            print(f"  ❄️  Loaded {len(processed)} claims into Snowflake\n")
            batch = []

if __name__ == "__main__":
    run()