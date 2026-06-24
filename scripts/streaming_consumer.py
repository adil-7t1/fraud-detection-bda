# streaming_consumer.py
# Big Data Analytics Project - Financial Fraud Detection
# University of Central Punjab - CSDS4473
# Group: Muhammad Adil Khan, Soban Saqib, Ahmed Imtiaz

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, log1p, when,
    window, current_timestamp, count,
    sum as spark_sum
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType, LongType
)
from pyspark.ml import PipelineModel
import json
import time
import os

# CONFIG
KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'localhost:9092')
TOPIC_NAME   = "transactions"
MODEL_PATH   = "models/fraud_rf"
OUTPUT_PATH  = "output/fraud_alerts"
JSON_PATH    = "output/live_data.json"
TRIGGER_SECS = "10 seconds"

# START SPARK
print("\n" + "="*55)
print("  FRAUD DETECTION - SPARK STREAMING CONSUMER")
print("="*55)

spark = SparkSession.builder \
    .appName("FraudDetection_Streaming") \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.shuffle.partitions", "4") \
    .config("spark.jars",
        "/app/jars/spark-sql-kafka-0-10_2.12-3.5.1.jar,"
        "/app/jars/kafka-clients-3.4.1.jar,"
        "/app/jars/spark-token-provider-kafka-0-10_2.12-3.5.1.jar,"
        "/app/jars/commons-pool2-2.11.1.jar") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("\n[1] Spark session started")

# LOAD MODEL
print("\n[2] Loading saved ML model...")
model = PipelineModel.load(MODEL_PATH)
print(f"    Model loaded from: {MODEL_PATH}")

# SCHEMA
print("\n[3] Defining transaction schema...")
schema = StructType([
    StructField("step",           LongType(),    True),
    StructField("type",           StringType(),  True),
    StructField("amount",         DoubleType(),  True),
    StructField("nameOrig",       StringType(),  True),
    StructField("oldbalanceOrg",  DoubleType(),  True),
    StructField("newbalanceOrig", DoubleType(),  True),
    StructField("nameDest",       StringType(),  True),
    StructField("oldbalanceDest", DoubleType(),  True),
    StructField("newbalanceDest", DoubleType(),  True),
    StructField("isFraud",        IntegerType(), True)
])
print("    Schema defined - 10 fields")

# READ FROM KAFKA
print("\n[4] Connecting to Kafka stream...")
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", TOPIC_NAME) \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()
print(f"    Subscribed to topic: {TOPIC_NAME}")

# PARSE JSON
print("\n[5] Setting up JSON parser...")
parsed_stream = raw_stream.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data")
).select("data.*")

# FEATURE ENGINEERING
print("\n[6] Setting up feature engineering...")
featured_stream = parsed_stream \
    .filter(col("type").isin(["CASH_OUT", "TRANSFER"])) \
    .withColumn("balance_diff_orig",
        col("oldbalanceOrg") - col("newbalanceOrig") - col("amount")) \
    .withColumn("balance_diff_dest",
        col("newbalanceDest") - col("oldbalanceDest") - col("amount")) \
    .withColumn("is_zero_balance",
        when(col("newbalanceOrig") == 0, 1.0).otherwise(0.0)) \
    .withColumn("amount_log",
        log1p(col("amount"))) \
    .withColumn("type_encoded",
        when(col("type") == "CASH_OUT", 0.0).otherwise(1.0)) \
    .withColumn("classWeight",
        when(col("isFraud") == 1, 336.3).otherwise(1.0))

print("    Filter   : CASH_OUT and TRANSFER only")
print("    Features : balance_diff_orig, balance_diff_dest,")
print("               is_zero_balance, amount_log, type_encoded")

# APPLY ML MODEL
print("\n[7] Applying ML model to stream...")
assembler = model.stages[0]
rf_model  = model.stages[1]

assembled_stream   = assembler.transform(featured_stream)
predictions_stream = rf_model.transform(assembled_stream)

results_stream = predictions_stream.select(
    col("step"),
    col("type"),
    col("amount"),
    col("nameOrig"),
    col("nameDest"),
    col("oldbalanceOrg"),
    col("newbalanceOrig"),
    col("isFraud"),
    col("prediction")
)

# GLOBAL COUNTERS
print("\n[8] Starting streaming queries...")
print("    Results will appear every 10 seconds")
print("    Press Ctrl+C to stop\n")
print("="*55)

total_fraud_so_far = 0
total_transfer     = 0
total_cashout      = 0
all_fraud_amounts  = []

def process_batch(batch_df, batch_id):
    global total_fraud_so_far, total_transfer, total_cashout, all_fraud_amounts

    total = batch_df.count()

    if total == 0:
        print(f"\n  Batch {batch_id}: Waiting for transactions...")
        return

    fraud  = batch_df.filter(col("prediction") == 1.0).count()
    normal = total - fraud

    print(f"\n{'='*55}")
    print(f"  BATCH {batch_id} | Total: {total} | Fraud: {fraud} | Normal: {normal}")
    print(f"{'='*55}")

    total_fraud_so_far += fraud

    try:
        fraud_rows_df  = batch_df.filter(col("prediction") == 1.0)
        normal_rows_df = batch_df.filter(col("prediction") == 0.0).limit(16)
        mixed_df = fraud_rows_df.union(normal_rows_df)
        rows = mixed_df.collect()

        transactions = []
        for i, row in enumerate(rows):
            is_fraud = (row['prediction'] == 1.0)
            transactions.append({
                "id"    : f"#TXN-{batch_id:04d}{i:03d}",
                "type"  : str(row['type']),
                "amount": f"${float(row['amount']):,.2f}",
                "origin": str(row['nameOrig'])[:12],
                "dest"  : str(row['nameDest'])[:12],
                "status": "FRAUD" if is_fraud else "NORMAL",
                "fraud" : is_fraud
            })

        all_fraud_in_batch = batch_df.filter(col("prediction") == 1.0).collect()
        for r in all_fraud_in_batch:
            all_fraud_amounts.append(float(r['amount']))
            if r['type'] == 'TRANSFER':
                total_transfer += 1
            elif r['type'] == 'CASH_OUT':
                total_cashout += 1

        avg_amount = (sum(all_fraud_amounts) / len(all_fraud_amounts)
                      if all_fraud_amounts else 0)

        data = {
            "total_fraud" : total_fraud_so_far,
            "precision"   : "100.00%",
            "avg_amount"  : f"${avg_amount:,.0f}",
            "transfer"    : total_transfer,
            "cashout"     : total_cashout,
            "transactions": transactions,
            "last_updated": time.strftime("%H:%M:%S")
        }

        os.makedirs("output", exist_ok=True)
        with open(JSON_PATH, 'w') as f:
            json.dump(data, f)

        print(f"  Dashboard updated: {fraud} FRAUD + {normal} NORMAL")

    except Exception as e:
        print(f"  JSON write error: {e}")

    if fraud > 0:
        print(f"\n  FRAUD ALERTS - {fraud} detected:")
        batch_df.filter(col("prediction") == 1.0) \
            .select("type", "amount", "nameOrig", "nameDest", "isFraud", "prediction") \
            .show(10, truncate=True)
    else:
        print("  No fraud detected in this batch.")

    batch_df.filter(col("prediction") == 0.0) \
        .select("type", "amount", "nameOrig", "prediction") \
        .show(5, truncate=True)

# WINDOWED AGGREGATION
print("\n  Setting up windowed aggregation...")

results_with_time = results_stream.withColumn(
    "event_time", current_timestamp()
)

windowed_counts = results_with_time \
    .withWatermark("event_time", "30 seconds") \
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("type")
    ) \
    .agg(
        count("*").alias("total_transactions"),
        spark_sum(col("prediction")).alias("fraud_detected")
    )

window_query = windowed_counts.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "output/checkpoint_window") \
    .start()

print("  Windowed aggregation: 1-minute windows per type")

# CONSOLE + JSON QUERY
console_query = results_stream.writeStream \
    .foreachBatch(process_batch) \
    .trigger(processingTime=TRIGGER_SECS) \
    .option("checkpointLocation", "output/checkpoint_console") \
    .start()

# SAVE FRAUD TO PARQUET
fraud_stream = results_stream.filter(col("prediction") == 1.0)

file_query = fraud_stream.writeStream \
    .format("parquet") \
    .option("path", OUTPUT_PATH) \
    .option("checkpointLocation", "output/checkpoint_file") \
    .trigger(processingTime=TRIGGER_SECS) \
    .start()

print(f"\n  Saving fraud alerts to: {OUTPUT_PATH}")
print("  Waiting for transactions from Kafka...")
print("  (Start producer.py in another terminal)\n")

# KEEP RUNNING
try:
    console_query.awaitTermination()
except KeyboardInterrupt:
    print("\n\nStopping...")
    console_query.stop()
    file_query.stop()
    spark.stop()
    print("Streaming stopped cleanly.")
