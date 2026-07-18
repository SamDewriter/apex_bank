from pyspark.sql import Window
from pyspark.sql.functions import broadcast, coalesce, col, monotonically_increasing_id, row_number, when

from config.config import (
    BRONZE_EXCHANGE_RATE_PATH,
    EXCHANGE_RATE_BASE_CURRENCY,
    SILVER_ACCOUNT_PATH,
    SILVER_BRANCH_PATH,
    SILVER_CUSTOMER_PATH,
    SILVER_TRANSACTION_PATH,
    UNIFIED_TRANSACTION_PATH,
)
from utils.spark_session import create_spark_session

spark = create_spark_session()

transactions = spark.read.format("delta").load(SILVER_TRANSACTION_PATH)
customers = spark.read.format("delta").load(SILVER_CUSTOMER_PATH)
accounts = spark.read.format("delta").load(SILVER_ACCOUNT_PATH)
branches = spark.read.format("delta").load(SILVER_BRANCH_PATH)
exchange_rates = spark.read.parquet(BRONZE_EXCHANGE_RATE_PATH)

latest_rate_window = Window.partitionBy("target_currency").orderBy(col("rate_date").desc())
latest_rates = (
    exchange_rates
        .withColumn("rn", row_number().over(latest_rate_window))
        .where(col("rn") == 1)
        .select("target_currency", "rate")
)

accounts_for_join = accounts.select(
    "account_id",
    col("customer_id").alias("account_customer_id"),
    "branch_id",
    "account_type",
)

enriched = (
    transactions.alias("t")
        .join(broadcast(accounts_for_join), on="account_id", how="left")
        .withColumn("customer_id", coalesce(col("t.customer_id"), col("account_customer_id")))
        .drop("account_customer_id")
        .join(broadcast(customers.select("customer_id", "first_name", "last_name", "kyc_status")), on="customer_id", how="left")
        .join(broadcast(branches.select("branch_id", "branch_name", "region", "country")), on="branch_id", how="left")
        .join(broadcast(latest_rates), col("currency") == col("target_currency"), how="left")
        .withColumn(
            "amount_usd",
            when(col("currency") == EXCHANGE_RATE_BASE_CURRENCY, col("amount"))
            .otherwise(col("amount") / col("rate")),
        )
        .withColumn("transaction_sk", monotonically_increasing_id())
        .drop("target_currency", "rate")
)

(
    enriched.write
        .mode("overwrite")
        .format("delta")
        .partitionBy("ingestion_date")
        .save(UNIFIED_TRANSACTION_PATH)
)

print("Unified transaction dataset built.")
