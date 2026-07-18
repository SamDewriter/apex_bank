from pyspark.sql.functions import monotonically_increasing_id

from config.config import GOLD_DIM_BRANCH_PATH, SILVER_BRANCH_PATH
from utils.spark_session import create_spark_session

spark = create_spark_session()

branches = spark.read.format("delta").load(SILVER_BRANCH_PATH)

dim_branch = branches.withColumn("branch_sk", monotonically_increasing_id())

(
    dim_branch.write
        .mode("overwrite")
        .format("delta")
        .save(GOLD_DIM_BRANCH_PATH)
)

print("dim_branch built.")
