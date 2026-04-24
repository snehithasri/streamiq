import json
import time
import random
from faker import Faker
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()
fake = Faker()

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

PROCEDURE_CODES = ['99213', '99214', '99215', '90837', '93000', '71046', '80053']
DIAGNOSIS_CODES = ['J06.9', 'I10', 'E11.9', 'M54.5', 'F32.9', 'Z00.00', 'K21.0']
INSURERS = ['BlueCross', 'Aetna', 'UnitedHealth', 'Cigna', 'Humana']

def generate_claim():
    return {
        "claim_id": fake.uuid4(),
        "patient_id": fake.bothify(text='PT-#####'),
        "provider_id": fake.bothify(text='PRV-####'),
        "insurer": random.choice(INSURERS),
        "procedure_code": random.choice(PROCEDURE_CODES),
        "diagnosis_code": random.choice(DIAGNOSIS_CODES),
        "claim_amount": round(random.uniform(50.0, 15000.0), 2),
        "submitted_at": fake.iso8601(),
        "status": random.choice(['submitted', 'pending', 'approved', 'denied']),
        "is_duplicate": random.random() < 0.05   # 5% chance of duplicate flag
    }

def run():
    print("🚀 StreamIQ Producer started — sending claims to Kafka...")
    count = 0
    while True:
        claim = generate_claim()
        producer.send('healthcare-claims', value=claim)
        count += 1
        print(f"  ✅ Sent claim #{count} | ID: {claim['claim_id']} | Amount: ${claim['claim_amount']}")
        time.sleep(0.5)  # 2 claims per second

if __name__ == "__main__":
    run()