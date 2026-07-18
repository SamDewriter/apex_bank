from pyspark.sql.functions import current_date, current_timestamp, expr, input_file_name

from config.config import BRONZE_MOBILE_BANKING_PATH, RAW_MOBILE_BANKING_PATH
from config.schema import mobile_banking_schema
from utils.spark_session import create_spark_session

spark = create_spark_session()

mobile_transactions = (
    spark.read
         .schema(mobile_banking_schema)
         .json(RAW_MOBILE_BANKING_PATH)
)

bronze_mobile = (
    mobile_transactions
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("ingestion_date", current_date())
        .withColumn("batch_id", expr("uuid()"))
        .withColumn("source_file", input_file_name())
)

(
    bronze_mobile.write
        .mode("append")
        .partitionBy("ingestion_date")
        .format("parquet")
        .save(BRONZE_MOBILE_BANKING_PATH)
)

print("Mobile banking ingestion completed.")
