from pyspark.sql.functions import col

from config.config import (
    GOLD_DIM_BRANCH_PATH,
    GOLD_DIM_CUSTOMER_PATH,
    GOLD_FACT_TRANSACTIONS_PATH,
    GOLD_REGULATORY_REPORTING_PATH,
)
from utils.spark_session import create_spark_session

spark = create_spark_session()

fact_transactions = spark.read.format("delta").load(GOLD_FACT_TRANSACTIONS_PATH)
dim_customer = spark.read.format("delta").load(GOLD_DIM_CUSTOMER_PATH).select(
    "customer_sk", "customer_id", "kyc_status", "national_id"
)
dim_branch = spark.read.format("delta").load(GOLD_DIM_BRANCH_PATH).select(
    "branch_sk", "branch_id", "region", "country"
)

regulatory_reporting = (
    fact_transactions
        .join(dim_customer, on="customer_sk", how="left")
        .join(dim_branch, on="branch_sk", how="left")
        .where(col("amount_usd") > 0)
        .select(
            "transaction_id", "transaction_timestamp", "channel", "transaction_type",
            "currency", "amount", "amount_usd", "status",
            "customer_id", "kyc_status", "national_id",
            "branch_id", "region", "country",
        )
)

(
    regulatory_reporting.write
        .mode("overwrite")
        .format("delta")
        .save(GOLD_REGULATORY_REPORTING_PATH)
)

print("regulatory_reporting dataset built.")
