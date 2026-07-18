from pyspark.sql.functions import col, initcap, lower, trim

from config.config import BRONZE_CUSTOMER_PATH, SILVER_CUSTOMER_PATH
from utils.delta_utils import upsert_to_delta
from utils.spark_session import create_spark_session

spark = create_spark_session()

customers = spark.read.parquet(BRONZE_CUSTOMER_PATH)

cleaned = (
    customers
        .where(col("customer_id").isNotNull())
        .withColumn("first_name", initcap(trim(col("first_name"))))
        .withColumn("last_name", initcap(trim(col("last_name"))))
        .withColumn("email", lower(trim(col("email"))))
        .dropDuplicates(["customer_id"])
)

upsert_to_delta(
    spark,
    updates=cleaned,
    target_path=SILVER_CUSTOMER_PATH,
    merge_keys=["customer_id"],
    order_col="updated_at",
)

print("Customer standardization completed.")
