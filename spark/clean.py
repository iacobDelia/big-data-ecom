import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "ecommerce-events")

# price e citit ca string, ca sa prindem si "130.76" trimis ca text
SCHEMA = """
    event_time STRING, event_type STRING, product_id LONG, category_code STRING,
    brand STRING, price STRING, user_id LONG, user_session STRING
"""
REQUIRED = ["event_time", "event_type", "product_id", "price", "user_id", "user_session"]


def clean(raw):
    events = (
        raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("event_type", F.lower(F.trim("event_type")))
        .withColumn("price", F.col("price").cast("double"))
    )
    return (
        events.dropna(subset=REQUIRED)  # JSON stricat + campuri lipsa
        .filter(F.col("event_type").isin("view", "cart", "purchase"))
        .filter(F.col("price") > 0)
        # evenimentele intarzie maxim 10 minute, lasam o marja
        .withWatermark("event_time", "15 minutes")
        .dropDuplicatesWithinWatermark(
            ["user_session", "event_type", "product_id", "event_time"]
        )
        .withColumn("event_date", F.to_date("event_time"))
    )


def main():
    spark = (
        SparkSession.builder.appName("clean-events")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )
    (
        clean(raw)
        .writeStream.format("parquet")
        .option("path", "/data/clean")
        .option("checkpointLocation", "/data/checkpoints/clean")
        .partitionBy("event_date")
        .trigger(processingTime="1 minute")
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
