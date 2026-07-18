from pyspark.sql.functions import current_date, current_timestamp, expr, input_file_name

from config.config import BRONZE_POS_PATH, RAW_POS_PATH
from config.schema import pos_schema
from utils.spark_session import create_spark_session

spark = create_spark_session()

pos_transactions = (
    spark.read
         .schema(pos_schema)
         .parquet(RAW_POS_PATH)
)

bronze_pos = (
    pos_transactions
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("ingestion_date", current_date())
        .withColumn("batch_id", expr("uuid()"))
        .withColumn("source_file", input_file_name())
)

(
    bronze_pos.write
        .mode("append")
        .partitionBy("ingestion_date")
        .format("parquet")
        .save(BRONZE_POS_PATH)
)

print("POS ingestion completed.")
