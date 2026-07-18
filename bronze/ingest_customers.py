from pyspark.sql.functions import current_date, current_timestamp, expr, lit

from config.config import BRONZE_CUSTOMER_PATH, CUSTOMER_INFO_TABLE
from utils.postgres_utils import read_postgres_table
from utils.spark_session import create_spark_session

spark = create_spark_session()

customers = read_postgres_table(spark, CUSTOMER_INFO_TABLE)

bronze_customers = (
    customers
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("ingestion_date", current_date())
        .withColumn("batch_id", expr("uuid()"))
        .withColumn("source_system", lit("customer_information_system"))
)

(
    bronze_customers.write
        .mode("append")
        .partitionBy("ingestion_date")
        .format("parquet")
        .save(BRONZE_CUSTOMER_PATH)
)

print("Customer ingestion completed.")
