from pyspark.sql.functions import col

from config.config import BAD_RECORDS_PATH, SILVER_TRANSACTION_PATH
from utils.spark_session import create_spark_session

spark = create_spark_session()

MANDATORY_FIELDS = ["transaction_id", "account_id", "amount", "status", "transaction_timestamp"]

standardized = spark.read.parquet(SILVER_TRANSACTION_PATH + "_standardized")

valid_condition = None
for field in MANDATORY_FIELDS:
    condition = col(field).isNotNull()
    valid_condition = condition if valid_condition is None else (valid_condition & condition)

valid_condition = valid_condition & (col("amount") > 0)

valid_transactions = standardized.where(valid_condition)
invalid_transactions = standardized.where(~valid_condition)

(
    valid_transactions.write
        .mode("overwrite")
        .format("parquet")
        .save(SILVER_TRANSACTION_PATH + "_validated")
)

(
    invalid_transactions.write
        .mode("append")
        .format("parquet")
        .save(BAD_RECORDS_PATH)
)

print(f"Validation completed: {valid_transactions.count()} valid, {invalid_transactions.count()} quarantined.")
