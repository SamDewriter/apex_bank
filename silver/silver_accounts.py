from pyspark.sql.functions import col, trim, upper

from config.config import BRONZE_ACCOUNT_PATH, SILVER_ACCOUNT_PATH
from utils.delta_utils import upsert_to_delta
from utils.spark_session import create_spark_session

spark = create_spark_session()

accounts = spark.read.parquet(BRONZE_ACCOUNT_PATH)

cleaned = (
    accounts
        .where(col("account_id").isNotNull() & col("customer_id").isNotNull())
        .withColumn("account_status", upper(trim(col("account_status"))))
        .withColumn("currency", upper(trim(col("currency"))))
        .dropDuplicates(["account_id"])
)

upsert_to_delta(
    spark,
    updates=cleaned,
    target_path=SILVER_ACCOUNT_PATH,
    merge_keys=["account_id"],
    order_col="updated_at",
)

print("Account standardization completed.")
