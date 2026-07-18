from pyspark.sql.functions import count
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import sum as spark_sum

from config.config import GOLD_CUSTOMER_360_PATH, GOLD_DIM_CUSTOMER_PATH, GOLD_FACT_TRANSACTIONS_PATH
from utils.spark_session import create_spark_session

spark = create_spark_session()

dim_customer = spark.read.format("delta").load(GOLD_DIM_CUSTOMER_PATH)
fact_transactions = spark.read.format("delta").load(GOLD_FACT_TRANSACTIONS_PATH)

customer_activity = (
    fact_transactions
        .groupBy("customer_sk")
        .agg(
            count("transaction_id").alias("lifetime_transactions"),
            spark_sum("amount_usd").alias("lifetime_amount_usd"),
            spark_max("transaction_timestamp").alias("last_transaction_at"),
        )
)

customer_360 = dim_customer.join(customer_activity, on="customer_sk", how="left")

(
    customer_360.write
        .mode("overwrite")
        .format("delta")
        .save(GOLD_CUSTOMER_360_PATH)
)

print("customer_360 built.")
