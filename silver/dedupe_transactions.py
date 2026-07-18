from pyspark.sql import Window
from pyspark.sql.functions import col, row_number

from config.config import SILVER_TRANSACTION_PATH
from utils.spark_session import create_spark_session

spark = create_spark_session()

validated = spark.read.parquet(SILVER_TRANSACTION_PATH + "_validated")

dedup_window = Window.partitionBy("transaction_id").orderBy(col("ingestion_timestamp").desc())

deduped = (
    validated
        .withColumn("row_num", row_number().over(dedup_window))
        .where(col("row_num") == 1)
        .drop("row_num")
)

(
    deduped.write
        .mode("overwrite")
        .format("parquet")
        .save(SILVER_TRANSACTION_PATH + "_deduped")
)

print(f"Deduplication completed: {deduped.count()} unique transactions.")
