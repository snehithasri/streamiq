import os
import snowflake.connector
from dotenv import load_dotenv

load_dotenv()

conn = snowflake.connector.connect(
    user=os.getenv("SNOWFLAKE_USER"),
    password=os.getenv("SNOWFLAKE_PASSWORD"),
    account=os.getenv("SNOWFLAKE_ACCOUNT"),
    warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
    database=os.getenv("SNOWFLAKE_DATABASE"),
    schema=os.getenv("SNOWFLAKE_SCHEMA")
)

cursor = conn.cursor()

def setup():
    print("❄️  Connecting to Snowflake...")

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS claims_stream (
            claim_id          VARCHAR(100),
            patient_id        VARCHAR(50),
            provider_id       VARCHAR(50),
            insurer           VARCHAR(100),
            procedure_code    VARCHAR(20),
            diagnosis_code    VARCHAR(20),
            claim_amount      FLOAT,
            submitted_at      VARCHAR(50),
            status            VARCHAR(50),
            is_duplicate      BOOLEAN,
            risk_flag         VARCHAR(20),
            duplicate_flag    VARCHAR(20),
            loaded_at         TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    print("✅ Table 'claims_stream' is ready in Snowflake!")
    print("   Columns: claim_id, patient_id, provider_id, insurer,")
    print("            procedure_code, diagnosis_code, claim_amount,")
    print("            submitted_at, status, risk_flag, duplicate_flag")

    cursor.close()
    conn.close()

if __name__ == "__main__":
    setup()