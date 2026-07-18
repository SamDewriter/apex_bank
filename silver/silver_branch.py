from pyspark.sql.functions import col, trim

from config.config import BRONZE_BRANCH_PATH, SILVER_BRANCH_PATH
from utils.spark_session import create_spark_session

spark = create_spark_session()

branches = (
    spark.read.parquet(BRONZE_BRANCH_PATH)
        .where(col("branch_id").isNotNull())
        .withColumn("branch_name", trim(col("branch_name")))
        .dropDuplicates(["branch_id"])
)

(
    branches.write
        .mode("overwrite")
        .format("delta")
        .save(SILVER_BRANCH_PATH)
)

print("Branch standardization completed.")
