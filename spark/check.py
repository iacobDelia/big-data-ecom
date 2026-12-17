import os
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATA_DIR = os.getenv("DATA_DIR", "/data")
spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("/data/clean")

df.show(50, truncate=False)
print("randuri:", df.count())
df.groupBy("event_type").count().show()
print("pret <= 0:", df.filter("price <= 0").count())
keys = ["user_session", "event_type", "product_id", "event_time"]
print("duplicate:", df.count() - df.dropDuplicates(keys).count())

RESULTS = os.path.join(DATA_DIR, "results")
EXPECTED = [
    "funnel", "top_products", "top_categories", "top_brands", "activity_per_minute",
    "session_stats", "also_viewed", "user_recommendations",
    "user_segments", "segment_summary", "kmeans_silhouette",
]
# ratele reale din generator/catalog/rates.json, cu o marja (generatorul e aleator)
CART_RATE = (3.0, 4.6)        # ~3.8%
PURCHASE_RATE = (35.0, 50.0)  # ~42%

passed, failed = [], []


def check(name, condition):
    (passed if condition else failed).append(name)
    print(("  OK    " if condition else "  PICAT ") + name)


def read(name):
    return spark.read.parquet(os.path.join(RESULTS, name))


def title(text):
    print(f"\n===== {text} =====")


# 2.1 exista toate rezultatele?
title("rezultate existente")
for name in EXPECTED:
    check(f"{name} exista", os.path.isdir(os.path.join(RESULTS, name)))
if failed:
    print("\nLipsesc rezultate. Asteapta 2-3 minute dupa pornire si incearca din nou.")
    raise SystemExit(1)

# 2.2 funnel
title("funnel")
f = read("funnel").first()
read("funnel").show(truncate=False)
check("views >= carts >= purchases", f["views"] >= f["carts"] >= f["purchases"])
check(f"cart_rate intre {CART_RATE[0]}% si {CART_RATE[1]}% (rates.json: ~3.8%)",
      CART_RATE[0] <= f["cart_rate"] <= CART_RATE[1])
check(f"purchase_rate intre {PURCHASE_RATE[0]}% si {PURCHASE_RATE[1]}% (rates.json: ~42%)",
      PURCHASE_RATE[0] <= f["purchase_rate"] <= PURCHASE_RATE[1])
age = (datetime.now(timezone.utc) - datetime.fromisoformat(f["computed_at"])).total_seconds()
print(f"  rezultatele au fost calculate acum {age:.0f} secunde")
check("rezultatele sunt recente (sub 5 minute) -> analiza ruleaza continuu", age < 300)

# 2.3 topuri
for name in ["top_products", "top_categories", "top_brands"]:
    title(name)
    df = read(name)
    df.show(5, truncate=False)
    check(f"{name}: cel mult 50 de randuri", df.count() <= 50)
    check(f"{name}: fara valori negative",
          df.filter((F.col("views") < 0) | (F.col("revenue") < 0)).count() == 0)

# 2.4 activitate pe minut
title("activity_per_minute (ultimele minute)")
act = read("activity_per_minute")
act.orderBy(F.desc("minute")).show(5, truncate=False)
check("activity_per_minute: are cel putin un minut", act.count() > 0)

# 2.5 sesiuni
title("session_stats")
s = read("session_stats").first()
read("session_stats").show(truncate=False)
check("conversion_rate intre 0 si 100", 0 <= s["conversion_rate"] <= 100)
check("durata medie a sesiunii >= 0", s["avg_duration_s"] >= 0)

# 2.6 also_viewed
title("also_viewed")
av = read("also_viewed")
av.show(5, truncate=False)
check("also_viewed: cel mult 5 produse pentru fiecare produs",
      av.groupBy("product_id").count().filter("count > 5").count() == 0)
check("also_viewed: un produs nu e recomandat lui insusi",
      av.filter(F.col("product_id") == F.col("also_viewed_id")).count() == 0)

# 2.7 recomandari ALS
title("user_recommendations (primul user)")
rec = read("user_recommendations")
rec.filter(F.col("user_id") == rec.agg(F.min("user_id")).first()[0]).show(truncate=False)
per_user = rec.groupBy("user_id").agg(F.count("*").alias("n"), F.countDistinct("product_id").alias("d"))
check("user_recommendations: cel mult 10 pe user", per_user.filter("n > 10").count() == 0)
check("user_recommendations: fara produse repetate la acelasi user",
      per_user.filter("n != d").count() == 0)
print(f"  {per_user.count()} useri au primit recomandari")

# 2.8 segmentare KMeans
title("segment_summary")
seg = read("user_segments")
summary = read("segment_summary")
summary.show(truncate=False)
check("segment_summary: suma userilor = numarul de useri din user_segments",
      summary.agg(F.sum("users")).first()[0] == seg.count())
check("user_segments: fiecare user apare o singura data",
      seg.count() == seg.select("user_id").distinct().count())
check("segmentul 'cumparatori' cheltuie cel mai mult",
      summary.orderBy(F.desc("avg_spent")).first()["segment_name"] == "cumparatori")

title("kmeans_silhouette")
sil = read("kmeans_silhouette")
sil.orderBy("k").show(truncate=False)
check("silhouette intre -1 si 1",
      sil.filter((F.col("silhouette") < -1) | (F.col("silhouette") > 1)).count() == 0)

# rezumat
title("REZULTAT data/results")
print(f"  {len(passed)} verificari trecute, {len(failed)} picate")
for name in failed:
    print(f"  PICAT: {name}")