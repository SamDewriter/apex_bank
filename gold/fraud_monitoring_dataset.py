from pyspark.sql.functions import col, count

from config.config import GOLD_FACT_TRANSACTIONS_PATH, GOLD_FRAUD_MONITORING_PATH
from utils.spark_session import create_spark_session

spark = create_spark_session()

HIGH_VALUE_THRESHOLD_USD = 10000
VELOCITY_THRESHOLD = 5

fact_transactions = spark.read.format("delta").load(GOLD_FACT_TRANSACTIONS_PATH)

daily_velocity = (
    fact_transactions
        .groupBy("account_sk", "date_key")
        .agg(count("transaction_id").alias("daily_transaction_count"))
)

fraud_monitoring = (
    fact_transactions
        .join(daily_velocity, on=["account_sk", "date_key"], how="left")
        .withColumn("is_high_value", col("amount_usd") >= HIGH_VALUE_THRESHOLD_USD)
        .withColumn("is_high_velocity", col("daily_transaction_count") >= VELOCITY_THRESHOLD)
        .withColumn("is_flagged", col("is_high_value") | col("is_high_velocity"))
        .where(col("is_flagged"))
)

(
    fraud_monitoring.write
        .mode("overwrite")
        .format("delta")
        .save(GOLD_FRAUD_MONITORING_PATH)
)

print(f"fraud_monitoring dataset built: {fraud_monitoring.count()} flagged transactions.")
