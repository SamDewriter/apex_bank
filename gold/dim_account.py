from pyspark.sql.functions import monotonically_increasing_id

from config.config import GOLD_DIM_ACCOUNT_PATH, SILVER_ACCOUNT_PATH
from utils.spark_session import create_spark_session

spark = create_spark_session()

accounts = spark.read.format("delta").load(SILVER_ACCOUNT_PATH)

dim_account = accounts.withColumn("account_sk", monotonically_increasing_id())

(
    dim_account.write
        .mode("overwrite")
        .format("delta")
        .save(GOLD_DIM_ACCOUNT_PATH)
)

print("dim_account built.")
