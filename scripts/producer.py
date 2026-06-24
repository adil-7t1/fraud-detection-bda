# producer.py
# Big Data Analytics Project — Financial Fraud Detection
# University of Central Punjab — CSDS4473
# Group: Muhammad Adil Khan, Soban Saqib, Ahmed Imtiaz

import csv
import json
import time
from kafka import KafkaProducer

# ─── CONFIG ───────────────────────────────────────────────────────
import os
KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'localhost:9092')
TOPIC_NAME   = 'transactions'
CSV_FILE     = 'data/transactions.csv'
SLEEP_TIME   = 0.05  # seconds between each transaction

# ─── START PRODUCER ───────────────────────────────────────────────
print("\n" + "="*50)
print("  FRAUD DETECTION — KAFKA PRODUCER")
print("="*50)

print("\n[1] Connecting to Kafka broker...")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

print(f"    Connected to: {KAFKA_BROKER}")
print(f"    Topic       : {TOPIC_NAME}")
print(f"    Data file   : {CSV_FILE}")
print(f"    Send rate   : 1 transaction every {SLEEP_TIME}s")

# ─── READ AND SEND ────────────────────────────────────────────────
print("\n[2] Starting transaction stream...")
print("    Press Ctrl+C to stop\n")

sent_count   = 0
fraud_count  = 0
error_count  = 0
start_time   = time.time()

try:
    with open(CSV_FILE, 'r') as file:
        reader = csv.DictReader(file)

        for row in reader:
            # build the transaction message
            transaction = {
                'step'           : int(row['step']),
                'type'           : row['type'],
                'amount'         : float(row['amount']),
                'nameOrig'       : row['nameOrig'],
                'oldbalanceOrg'  : float(row['oldbalanceOrg']),
                'newbalanceOrig' : float(row['newbalanceOrig']),
                'nameDest'       : row['nameDest'],
                'oldbalanceDest' : float(row['oldbalanceDest']),
                'newbalanceDest' : float(row['newbalanceDest']),
                'isFraud'        : int(row['isFraud'])
            }

            # send to kafka
            producer.send(TOPIC_NAME, value=transaction)
            sent_count += 1

            # count fraud for display
            if transaction['isFraud'] == 1:
                fraud_count += 1

            # print progress every 500 transactions
            if sent_count % 500 == 0:
                elapsed  = time.time() - start_time
                rate     = sent_count / elapsed
                print(
                    f"  Sent: {sent_count:>8,} transactions | "
                    f"Fraud: {fraud_count:>5,} | "
                    f"Rate: {rate:>6.1f} tx/sec | "
                    f"Time: {elapsed:>6.1f}s"
                )

            # wait before sending next
            time.sleep(SLEEP_TIME)

except KeyboardInterrupt:
    print("\n\n  Stopped by user (Ctrl+C)")

except Exception as e:
    print(f"\n  Error: {e}")
    error_count += 1

finally:
    # flush and close producer
    producer.flush()
    producer.close()

    elapsed = time.time() - start_time
    print("\n" + "="*50)
    print("  PRODUCER SUMMARY")
    print("="*50)
    print(f"  Total sent  : {sent_count:,}")
    print(f"  Fraud sent  : {fraud_count:,}")
    print(f"  Errors      : {error_count}")
    print(f"  Total time  : {elapsed:.1f} seconds")
    print(f"  Avg rate    : {sent_count/elapsed:.1f} tx/sec")
    print("="*50)