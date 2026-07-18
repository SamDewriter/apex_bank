from pyspark.sql.functions import col, to_date

from config.config import (
    GOLD_DIM_ACCOUNT_PATH,
    GOLD_DIM_BRANCH_PATH,
    GOLD_DIM_CUSTOMER_PATH,
    GOLD_DIM_DATE_PATH,
    GOLD_FACT_TRANSACTIONS_PATH,
    UNIFIED_TRANSACTION_PATH,
)
from utils.spark_session import create_spark_session

spark = create_spark_session()

unified = spark.read.format("delta").load(UNIFIED_TRANSACTION_PATH)
dim_customer = spark.read.format("delta").load(GOLD_DIM_CUSTOMER_PATH).select("customer_id", "customer_sk")
dim_account = spark.read.format("delta").load(GOLD_DIM_ACCOUNT_PATH).select("account_id", "account_sk")
dim_branch = spark.read.format("delta").load(GOLD_DIM_BRANCH_PATH).select("branch_id", "branch_sk")
dim_date = spark.read.format("delta").load(GOLD_DIM_DATE_PATH).select("date_key")

fact_transactions = (
    unified
        .withColumn("date_key", to_date(col("transaction_timestamp")))
        .join(dim_customer, on="customer_id", how="left")
        .join(dim_account, on="account_id", how="left")
        .join(dim_branch, on="branch_id", how="left")
        .join(dim_date, on="date_key", how="left")
        .select(
            "transaction_sk", "transaction_id", "customer_sk", "account_sk", "branch_sk",
            "date_key", "channel", "transaction_type", "currency", "amount", "amount_usd",
            "status", "transaction_timestamp",
        )
)

(
    fact_transactions.write
        .mode("overwrite")
        .format("delta")
        .partitionBy("date_key")
        .save(GOLD_FACT_TRANSACTIONS_PATH)
)

print("fact_transactions built.")
