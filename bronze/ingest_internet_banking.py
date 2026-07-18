from pyspark.sql.functions import current_date, current_timestamp, expr, input_file_name

from config.config import BRONZE_INTERNET_BANKING_PATH, RAW_INTERNET_BANKING_PATH
from config.schema import internet_banking_schema
from utils.spark_session import create_spark_session

spark = create_spark_session()

internet_transactions = (
    spark.read
         .schema(internet_banking_schema)
         .json(RAW_INTERNET_BANKING_PATH)
)

bronze_internet = (
    internet_transactions
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("ingestion_date", current_date())
        .withColumn("batch_id", expr("uuid()"))
        .withColumn("source_file", input_file_name())
)

(
    bronze_internet.write
        .mode("append")
        .partitionBy("ingestion_date")
        .format("parquet")
        .save(BRONZE_INTERNET_BANKING_PATH)
)

print("Internet banking ingestion completed.")
