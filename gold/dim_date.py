from pyspark.sql.functions import col, date_format, dayofmonth, dayofweek, month, quarter, weekofyear, year

from config.config import GOLD_DATE_RANGE_END, GOLD_DATE_RANGE_START, GOLD_DIM_DATE_PATH
from utils.spark_session import create_spark_session

spark = create_spark_session()

date_range = spark.sql(
    f"SELECT explode(sequence(to_date('{GOLD_DATE_RANGE_START}'), "
    f"to_date('{GOLD_DATE_RANGE_END}'), interval 1 day)) AS date_key"
)

dim_date = (
    date_range
        .withColumn("year", year(col("date_key")))
        .withColumn("quarter", quarter(col("date_key")))
        .withColumn("month", month(col("date_key")))
        .withColumn("day", dayofmonth(col("date_key")))
        .withColumn("day_of_week", dayofweek(col("date_key")))
        .withColumn("week_of_year", weekofyear(col("date_key")))
        .withColumn("month_name", date_format(col("date_key"), "MMMM"))
        .withColumn("day_name", date_format(col("date_key"), "EEEE"))
        .withColumn("is_weekend", dayofweek(col("date_key")).isin(1, 7))
)

(
    dim_date.write
        .mode("overwrite")
        .format("delta")
        .save(GOLD_DIM_DATE_PATH)
)

print("dim_date built.")
