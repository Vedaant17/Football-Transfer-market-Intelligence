
import sys

sys.path.append("/app")
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from schemas.transfer_schema import transfer_schema

spark = (
    SparkSession.builder
    .appName("FootballTransferStreaming")
    .getOrCreate()
)

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "football-transfers")
    .option("startingOffsets", "earliest")
    .load()
)

bronze_df = df.selectExpr(
    "CAST(value AS STRING) as transfer_data"
)

silver_df = (
    bronze_df
    .select(
        from_json(
            col("transfer_data"),
            transfer_schema
        ).alias("data")
    )
    .select("data.*")
)

query = (
    silver_df.writeStream
    .format("parquet")
    .option(
        "path",
        "/app/data/silver/transfers"
    )
    .option(
        "checkpointLocation",
        "/app/data/checkpoints/transfers"
    )
    .outputMode("append")
    .start()
)

query.awaitTermination()