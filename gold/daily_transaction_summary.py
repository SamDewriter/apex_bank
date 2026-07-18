from pyspark.sql.functions import col, count
from pyspark.sql.functions import sum as spark_sum
from pyspark.sql.functions import when

from config.config import GOLD_DAILY_TRANSACTION_SUMMARY_PATH, GOLD_FACT_TRANSACTIONS_PATH
from utils.spark_session import create_spark_session

spark = create_spark_session()

fact_transactions = spark.read.format("delta").load(GOLD_FACT_TRANSACTIONS_PATH)

daily_summary = (
    fact_transactions
        .groupBy("date_key", "channel")
        .agg(
            count("transaction_id").alias("total_transactions"),
            spark_sum("amount_usd").alias("total_amount_usd"),
            spark_sum(when(col("status") == "SUCCESSFUL", 1).otherwise(0)).alias("successful_transactions"),
            spark_sum(when(col("status") == "FAILED", 1).otherwise(0)).alias("failed_transactions"),
            spark_sum(when(col("status") == "REVERSED", 1).otherwise(0)).alias("reversed_transactions"),
        )
)

(
    daily_summary.write
        .mode("overwrite")
        .format("delta")
        .partitionBy("date_key")
        .save(GOLD_DAILY_TRANSACTION_SUMMARY_PATH)
)

print("daily_transaction_summary built.")
