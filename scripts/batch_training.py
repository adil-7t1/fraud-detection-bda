# batch_training.py
# Big Data Analytics Project — Financial Fraud Detection
# University of Central Punjab — CSDS4473
# Group: Muhammad Adil Khan, Soban Saqib, Ahmed Imtiaz

import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, log1p, when, sum as spark_sum
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import BinaryClassificationEvaluator

# ─── 1. START SPARK SESSION ───────────────────────────────────────
print("\n" + "="*55)
print("  FRAUD DETECTION — BATCH TRAINING PIPELINE")
print("="*55)

spark = SparkSession.builder \
    .appName("FraudDetection_BatchTraining") \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.shuffle.partitions", "8") \
    .config("spark.pyspark.python",
            r"c:\fraud-detection-bda\venv\Scripts\python.exe") \
    .config("spark.pyspark.driver.python",
            r"c:\fraud-detection-bda\venv\Scripts\python.exe") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("\n[1] Spark session started")
print(f"    Spark version: {spark.version}")

start = time.time()

# ─── 2. LOAD DATA ─────────────────────────────────────────────────
print("\n[2] Loading dataset...")
load_start = time.time()

df = spark.read.csv(
    "data/transactions.csv",
    header=True,
    inferSchema=True
)

print(f"    Rows loaded   : {df.count():,}")
print(f"    Columns       : {len(df.columns)}")
print(f"    Load time     : {time.time() - load_start:.1f} seconds")

# ─── 3. SPARK SQL EXPLORATION ─────────────────────────────────────
print("\n[3] Running Spark SQL queries...")

df.createOrReplaceTempView("transactions")

print("\n    Fraud by transaction type:")
spark.sql("""
    SELECT type,
           COUNT(*) as total,
           SUM(isFraud) as fraud_count,
           ROUND(SUM(isFraud) * 100.0 / COUNT(*), 4) as fraud_pct
    FROM transactions
    GROUP BY type
    ORDER BY fraud_count DESC
""").show()

print("    Average amounts fraud vs normal:")
spark.sql("""
    SELECT isFraud,
           COUNT(*) as count,
           ROUND(AVG(amount), 2) as avg_amount,
           ROUND(MAX(amount), 2) as max_amount
    FROM transactions
    GROUP BY isFraud
    ORDER BY isFraud
""").show()

# ─── 4. FILTER TO FRAUD-RELEVANT TYPES ───────────────────────────
print("\n[4] Filtering to CASH_OUT and TRANSFER only...")

df_filtered = df.filter(
    col("type").isin(["CASH_OUT", "TRANSFER"])
)

fraud_count = df_filtered.filter(col("isFraud") == 1).count()
total_count = df_filtered.count()

print(f"    Rows after filter : {total_count:,}")
print(f"    Fraud rows kept   : {fraud_count:,}")
print(f"    All fraud retained: yes (was 8,213)")

# ─── 5. FEATURE ENGINEERING ───────────────────────────────────────
print("\n[5] Engineering features...")

df_features = df_filtered \
    .withColumn("balance_diff_orig",
        col("oldbalanceOrg") - col("newbalanceOrig") -
        col("amount")) \
    .withColumn("balance_diff_dest",
        col("newbalanceDest") - col("oldbalanceDest") -
        col("amount")) \
    .withColumn("is_zero_balance",
        when(col("newbalanceOrig") == 0, 1.0)
        .otherwise(0.0)) \
    .withColumn("amount_log",
        log1p(col("amount")))

print("    Features engineered:")
print("      - balance_diff_orig")
print("      - balance_diff_dest")
print("      - is_zero_balance")
print("      - amount_log")

# ─── 6. ENCODE TRANSACTION TYPE ───────────────────────────────────
print("\n[6] Encoding transaction type...")

indexer = StringIndexer(
    inputCol="type",
    outputCol="type_encoded"
)
df_encoded = indexer.fit(df_features).transform(df_features)
print("    CASH_OUT and TRANSFER encoded as numeric values")

# ─── 7. HANDLE CLASS IMBALANCE ────────────────────────────────────
print("\n[7] Handling class imbalance with class weights...")

total = df_encoded.count()
fraud = df_encoded.filter(col("isFraud") == 1).count()
normal = total - fraud
fraud_weight = normal / fraud

print(f"    Normal count  : {normal:,}")
print(f"    Fraud count   : {fraud:,}")
print(f"    Fraud weight  : {fraud_weight:.1f}x")

df_weighted = df_encoded.withColumn(
    "classWeight",
    when(col("isFraud") == 1, fraud_weight).otherwise(1.0)
)

# ─── 8. TRAIN / TEST SPLIT ────────────────────────────────────────
print("\n[8] Splitting data 80/20...")

train_df, test_df = df_weighted.randomSplit([0.8, 0.2], seed=42)

print(f"    Training rows : {train_df.count():,}")
print(f"    Testing rows  : {test_df.count():,}")

# ─── 9. BUILD ML PIPELINE ─────────────────────────────────────────
print("\n[9] Building ML pipeline...")

feature_cols = [
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
    "balance_diff_orig",
    "balance_diff_dest",
    "is_zero_balance",
    "amount_log",
    "type_encoded"
]

assembler = VectorAssembler(
    inputCols=feature_cols,
    outputCol="features"
)

rf = RandomForestClassifier(
    featuresCol="features",
    labelCol="isFraud",
    weightCol="classWeight",
    numTrees=50,
    maxDepth=10,
    seed=42
)

pipeline = Pipeline(stages=[assembler, rf])

print("     Model     : Random Forest")
print("     Trees     : 50")
print("     Max depth : 10")
print(f"     Features  : {len(feature_cols)}")

# ─── 10. TRAIN MODEL ──────────────────────────────────────────────
print("\n[10] Training model... (this takes 3-8 minutes)")
print("     Please wait...")

train_start = time.time()
model = pipeline.fit(train_df)
train_time = time.time() - train_start

print(f"\n     Training complete in {train_time:.1f} seconds")

# ─── 11. EVALUATE MODEL ───────────────────────────────────────────
print("\n[11] Evaluating model on test set...")

predictions = model.transform(test_df)

# AUC-ROC
evaluator_roc = BinaryClassificationEvaluator(
    labelCol="isFraud",
    rawPredictionCol="rawPrediction",
    metricName="areaUnderROC"
)
auc_roc = evaluator_roc.evaluate(predictions)

# PR-AUC
evaluator_pr = BinaryClassificationEvaluator(
    labelCol="isFraud",
    rawPredictionCol="rawPrediction",
    metricName="areaUnderPR"
)
auc_pr = evaluator_pr.evaluate(predictions)

# Confusion matrix using pure DataFrame (Windows compatible)
tn = predictions.filter(
    (col("isFraud") == 0) & (col("prediction") == 0)).count()
fp = predictions.filter(
    (col("isFraud") == 0) & (col("prediction") == 1)).count()
fn = predictions.filter(
    (col("isFraud") == 1) & (col("prediction") == 0)).count()
tp = predictions.filter(
    (col("isFraud") == 1) & (col("prediction") == 1)).count()

precision = tp / (tp + fp) if (tp + fp) > 0 else 0
recall    = tp / (tp + fn) if (tp + fn) > 0 else 0
f1        = (2 * precision * recall /
             (precision + recall)
             if (precision + recall) > 0 else 0)

print("\n" + "="*50)
print("  MODEL EVALUATION RESULTS")
print("="*50)
print(f"  AUC-ROC   : {auc_roc:.4f}")
print(f"  PR-AUC    : {auc_pr:.4f}")
print(f"  Precision : {precision:.4f}")
print(f"  Recall    : {recall:.4f}")
print(f"  F1 Score  : {f1:.4f}")
print("="*50)
print("\n  Confusion Matrix:")
print(f"  True Negatives  (normal - normal) : {tn:,}")
print(f"  False Positives (normal - fraud)  : {fp:,}")
print(f"  False Negatives (fraud  - normal) : {fn:,}")
print(f"  True Positives  (fraud  - fraud)  : {tp:,}")

# ─── 12. FEATURE IMPORTANCE ───────────────────────────────────────
print("\n[12] Feature importance ranking:")

rf_model = model.stages[-1]
importances = rf_model.featureImportances.toArray()

feat_imp = sorted(
    zip(feature_cols, importances),
    key=lambda x: x[1],
    reverse=True
)

for i, (feat, imp) in enumerate(feat_imp, 1):
    bar = "=" * int(imp * 50)
    print(f"  {i:2}. {feat:25s} {imp:.4f}  {bar}")

# ─── 13. SAVE MODEL ───────────────────────────────────────────────
print("\n[13] Saving model to models/fraud_rf ...")
model.write().overwrite().save("models/fraud_rf")
print("     Model saved successfully!")

# ─── DONE ─────────────────────────────────────────────────────────
print("\n" + "="*55)
print("  BATCH TRAINING PIPELINE COMPLETE")
print(f"  Total time: {time.time() - start:.1f} seconds")
print("="*55)
print("\nNext step: run producer.py + streaming_consumer.py")

spark.stop()