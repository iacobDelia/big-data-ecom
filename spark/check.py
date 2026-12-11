from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
df = spark.read.parquet("/data/clean")

df.show(50, truncate=False)
print("randuri:", df.count())
df.groupBy("event_type").count().show()
print("pret <= 0:", df.filter("price <= 0").count())
keys = ["user_session", "event_type", "product_id", "event_time"]
print("duplicate:", df.count() - df.dropDuplicates(keys).count())