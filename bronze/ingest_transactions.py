from pyspark.sql.functions import (
    current_timestamp,
    current_date,
    input_file_name,
    lit,
    expr
)

from utils.spark_session import create_spark_session
from config.schema import transaction_schema
from config.config import RAW_TRANSACTION_PATH, BRONZE_TRANSACTION_PATH

spark = create_spark_session()

transactions = (
    spark.read
         .schema(transaction_schema)
         .parquet(RAW_TRANSACTION_PATH)
)

bronze_transactions = (
    transactions
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("ingestion_date", current_date())
        .withColumn("batch_id", expr("uuid()"))
        .withColumn("source_file", input_file_name())
)

(
    bronze_transactions.write
        .mode("append")
        .partitionBy("ingestion_date")
        .format("parquet")
        .save(BRONZE_TRANSACTION_PATH)
)

print("Transaction ingestion completed.")