from pyspark.sql.functions import current_date, current_timestamp, expr, lit

from config.config import BRONZE_ACCOUNT_PATH, CORE_BANKING_ACCOUNTS_TABLE
from utils.postgres_utils import read_postgres_table
from utils.spark_session import create_spark_session

spark = create_spark_session()

accounts = read_postgres_table(spark, CORE_BANKING_ACCOUNTS_TABLE)

bronze_accounts = (
    accounts
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("ingestion_date", current_date())
        .withColumn("batch_id", expr("uuid()"))
        .withColumn("source_system", lit("core_banking_system"))
)

(
    bronze_accounts.write
        .mode("append")
        .partitionBy("ingestion_date")
        .format("parquet")
        .save(BRONZE_ACCOUNT_PATH)
)

print("Account ingestion completed.")
