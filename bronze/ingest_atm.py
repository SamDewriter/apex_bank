from pyspark.sql.functions import current_date, current_timestamp, expr, input_file_name

from config.config import BRONZE_ATM_PATH, RAW_ATM_PATH
from config.schema import atm_schema
from utils.spark_session import create_spark_session

spark = create_spark_session()

atm_transactions = (
    spark.read
         .option("header", "true")
         .schema(atm_schema)
         .csv(RAW_ATM_PATH)
)

bronze_atm = (
    atm_transactions
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("ingestion_date", current_date())
        .withColumn("batch_id", expr("uuid()"))
        .withColumn("source_file", input_file_name())
)

(
    bronze_atm.write
        .mode("append")
        .partitionBy("ingestion_date")
        .format("parquet")
        .save(BRONZE_ATM_PATH)
)

print("ATM ingestion completed.")
