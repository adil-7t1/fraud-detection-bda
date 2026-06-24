# update_dashboard.py
# Big Data Analytics Project - Financial Fraud Detection
# University of Central Punjab - CSDS4473
# Group: Muhammad Adil Khan, Soban Saqib, Ahmed Imtiaz

import pandas as pd
import json
import glob
import os
import time

FRAUD_PATH  = "output/fraud_alerts"
NORMAL_PATH = "output/normal_txns"
JSON_PATH   = "output/live_data.json"

print("Dashboard updater started...")
print(f"Fraud path  : {FRAUD_PATH}")
print(f"Normal path : {NORMAL_PATH}")
print(f"Writing to  : {JSON_PATH}")
print("Press Ctrl+C to stop\n")

counter         = 0
fraud_position  = 0
normal_position = 0

def load_parquet(path):
    files = glob.glob(f"{path}/*.parquet")
    if not files:
        return pd.DataFrame()
    dfs = []
    for f in files:
        try:
            dfs.append(pd.read_parquet(f))
        except:
            pass
    if not dfs:
        return pd.DataFrame()
    return pd.concat(dfs).reset_index(drop=True)

while True:
    try:
        # ── LOAD REAL DATA FROM SPARK PARQUET ────────────────────
        fraud_df  = load_parquet(FRAUD_PATH)
        normal_df = load_parquet(NORMAL_PATH)

        total_fraud  = len(fraud_df)
        total_normal = len(normal_df)

        precision  = (fraud_df['isFraud'].sum() / total_fraud * 100
                      if total_fraud > 0 else 0)
        avg_amount = (float(fraud_df['amount'].mean())
                      if total_fraud > 0 else 0)
        transfer   = int(len(fraud_df[fraud_df['type'] == 'TRANSFER'])) if total_fraud > 0 else 0
        cashout    = int(len(fraud_df[fraud_df['type'] == 'CASH_OUT'])) if total_fraud > 0 else 0

        # ── FRAUD — rotating window ───────────────────────────────
        fraud_txns = []
        if total_fraud > 0:
            start   = fraud_position % total_fraud
            indices = [(start + i) % total_fraud for i in range(min(4, total_fraud))]
            recent  = fraud_df.iloc[indices].copy()
            fraud_position += 4

            for i, (_, row) in enumerate(recent.iterrows()):
                fraud_txns.append({
                    "id"    : f"#TXN-F{(fraud_position - 4 + i) % 99999:05d}",
                    "type"  : str(row['type']),
                    "amount": f"${float(row['amount']):,.2f}",
                    "origin": str(row['nameOrig'])[:12],
                    "dest"  : str(row['nameDest'])[:12],
                    "status": "FRAUD",
                    "fraud" : True
                })

        # ── NORMAL — rotating window ──────────────────────────────
        normal_txns = []
        if total_normal > 0:
            start   = normal_position % total_normal
            indices = [(start + i) % total_normal for i in range(min(6, total_normal))]
            sample  = normal_df.iloc[indices].copy()
            normal_position += 6

            for i, (_, row) in enumerate(sample.iterrows()):
                normal_txns.append({
                    "id"    : f"#TXN-N{(normal_position - 6 + i) % 99999:05d}",
                    "type"  : str(row['type']),
                    "amount": f"${float(row['amount']):,.2f}",
                    "origin": str(row['nameOrig'])[:12],
                    "dest"  : str(row['nameDest'])[:12],
                    "status": "NORMAL",
                    "fraud" : False
                })

        # ── COMBINE REAL FRAUD + REAL NORMAL ─────────────────────
        mixed = fraud_txns + normal_txns

        # ── WRITE JSON ────────────────────────────────────────────
        data = {
            "total_fraud" : total_fraud,
            "precision"   : f"{precision:.2f}%",
            "avg_amount"  : f"${avg_amount:,.0f}",
            "transfer"    : transfer,
            "cashout"     : cashout,
            "transactions": mixed,
            "last_updated": time.strftime("%H:%M:%S")
        }

        os.makedirs("output", exist_ok=True)
        with open(JSON_PATH, 'w') as f:
            json.dump(data, f)

        counter += 1
        print(f"[{time.strftime('%H:%M:%S')}] "
              f"Fraud: {total_fraud} | "
              f"Normal: {total_normal} | "
              f"Showing {len(fraud_txns)}F + {len(normal_txns)}N | "
              f"Update #{counter}")

    except Exception as e:
        print(f"Error: {e}")

    time.sleep(3)
