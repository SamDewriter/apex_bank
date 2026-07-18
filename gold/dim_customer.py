from pyspark.sql.functions import monotonically_increasing_id

from config.config import GOLD_DIM_CUSTOMER_PATH, SILVER_CUSTOMER_PATH
from utils.spark_session import create_spark_session

spark = create_spark_session()

customers = spark.read.format("delta").load(SILVER_CUSTOMER_PATH)

dim_customer = customers.withColumn("customer_sk", monotonically_increasing_id())

(
    dim_customer.write
        .mode("overwrite")
        .format("delta")
        .save(GOLD_DIM_CUSTOMER_PATH)
)

print("dim_customer built.")
