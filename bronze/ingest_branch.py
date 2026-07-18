from pyspark.sql.functions import current_date, current_timestamp, expr, input_file_name

from config.config import BRONZE_BRANCH_PATH, RAW_BRANCH_PATH
from config.schema import branch_schema
from utils.spark_session import create_spark_session

spark = create_spark_session()

branches = (
    spark.read
         .option("header", "true")
         .schema(branch_schema)
         .csv(RAW_BRANCH_PATH)
)

bronze_branches = (
    branches
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("ingestion_date", current_date())
        .withColumn("batch_id", expr("uuid()"))
        .withColumn("source_file", input_file_name())
)

(
    bronze_branches.write
        .mode("append")
        .partitionBy("ingestion_date")
        .format("parquet")
        .save(BRONZE_BRANCH_PATH)
)

print("Branch ingestion completed.")
