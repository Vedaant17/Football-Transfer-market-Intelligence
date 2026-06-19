# transformations/build_gold_club_spending.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    sum,
    count,
    avg
)

spark = (
    SparkSession.builder
    .appName("GoldClubSpending")
    .getOrCreate()
)

silver_df = spark.read.parquet(
    "/app/data/silver/transfers"
)

gold_df = (
    silver_df
    .groupBy("to_club")
    .agg(
        sum("fee_million_eur").alias("total_spend"),
        count("*").alias("transfer_count"),
        avg("fee_million_eur").alias("avg_transfer_fee")
    )
)

gold_df.show(truncate=False)

gold_df.write.mode("overwrite").parquet(
    "/app/data/gold/club_spending"
)