"""
Analiza data science pe evenimentele curatate de spark/clean.py.

Citeste:  /data/clean/    (parquet, scris continuu de serviciul `spark`)
Scrie:    /data/results/  (parquet, un folder pentru fiecare rezultat)

Ruleaza in bucla: la fiecare INTERVAL_SECONDS secunde reface toate analizele
pe toate datele adunate pana atunci si suprascrie rezultatele.

Rezultate (fiecare e un folder in data/results/):
  funnel                 view -> cart -> purchase, pe total
  top_products           produsele cu cele mai multe cumparari / vizualizari
  top_categories         categoriile, cu venit si rata de conversie
  top_brands             brandurile, cu venit si rata de conversie
  activity_per_minute    cate evenimente de fiecare tip au fost in fiecare minut
  session_stats          statistici despre sesiuni (durata, conversie)
  also_viewed            "cine a vazut X a vazut si Y" (produse vazute in aceeasi sesiune)
  user_recommendations   10 produse recomandate fiecarui user (ALS din Spark MLlib)
  user_segments          fiecare user si grupul (segmentul) din care face parte (KMeans)
  segment_summary        cum arata fiecare segment, in medie
  kmeans_silhouette      cat de bine se separa grupurile pentru k = 2..6
"""

import os
import shutil
import time
from datetime import datetime, timezone

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.recommendation import ALS
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

DATA_DIR = os.getenv("DATA_DIR", "/data")
CLEAN = os.path.join(DATA_DIR, "clean")
RESULTS = os.path.join(DATA_DIR, "results")
INTERVAL_SECONDS = int(os.getenv("INTERVAL_SECONDS", "120"))
RUN_ONCE = os.getenv("RUN_ONCE", "0") == "1"  # 1 = ruleaza o singura data (pt teste)

TOP_N = 50
RECS_PER_USER = 10
# cat de "puternica" e fiecare actiune pentru recomandari
WEIGHTS = {"view": 1.0, "cart": 3.0, "purchase": 5.0}
# KMeans: in cate grupuri impartim userii si dupa ce caracteristici
KMEANS_K = int(os.getenv("KMEANS_K", "3"))
# (pretul mediu vazut nu e folosit la grupare: ar imparti userii dupa ce produse s-au
#  nimerit sa vada, nu dupa cum se comporta; il pastram doar ca informatie in rezumat)
SEGMENT_FEATURES = ["views", "carts", "purchases", "spent"]
# nume pentru cele 3 segmente, in ordinea: cheltuie cel mai putin -> cheltuie cel mai mult
SEGMENT_NAMES = ["doar se uita", "abandoneaza cosul", "cumparatori"]


# ---------------------------------------------------------------- utilitare

def has_data():
    """data/clean exista si are cel putin un fisier parquet."""
    if not os.path.isdir(CLEAN):
        return False
    for _, _, files in os.walk(CLEAN):
        if any(f.endswith(".parquet") for f in files):
            return True
    return False


def save(df, name):
    """
    Scrie rezultatul intai intr-un folder temporar, apoi il muta peste cel vechi.
    Asa vizualizarea nu prinde niciodata un rezultat scris pe jumatate.
    coalesce(1) = un singur fisier parquet, usor de citit si cu pandas.
    """
    final = os.path.join(RESULTS, name)
    tmp = os.path.join(RESULTS, f"_tmp_{name}")
    df.coalesce(1).write.mode("overwrite").parquet(tmp)
    shutil.rmtree(final, ignore_errors=True)
    os.rename(tmp, final)


def counts_by_type(df, *group_cols):
    """Pentru fiecare grup: cate view / cart / purchase, venit si rate de conversie."""
    return (
        df.groupBy(*group_cols)
        .agg(
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("carts"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
            F.round(
                F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0)), 2
            ).alias("revenue"),
        )
        # rate in procente (impartirea la 0 da null in Spark, nu eroare)
        .withColumn("cart_rate", F.round(F.col("carts") / F.col("views") * 100, 2))
        .withColumn(
            "purchase_rate", F.round(F.col("purchases") / F.col("carts") * 100, 2)
        )
    )


# ---------------------------------------------------------------- analize

def funnel(df):
    return counts_by_type(df).withColumn(
        "computed_at", F.lit(datetime.now(timezone.utc).isoformat(timespec="seconds"))
    )


def top_products(df):
    return (
        counts_by_type(df, "product_id", "category_code", "brand")
        .join(
            df.groupBy("product_id").agg(F.round(F.avg("price"), 2).alias("price")),
            "product_id",
        )
        .orderBy(F.desc("purchases"), F.desc("views"))
        .limit(TOP_N)
    )


def top_by(df, column):
    """Topul pe categorie sau brand. Valorile lipsa devin 'necunoscut'."""
    return (
        counts_by_type(df.fillna({column: "necunoscut"}), column)
        .orderBy(F.desc("revenue"), F.desc("views"))
        .limit(TOP_N)
    )


def activity_per_minute(df):
    return (
        df.withColumn("minute", F.date_trunc("minute", "event_time"))
        .groupBy("minute")
        .pivot("event_type", ["view", "cart", "purchase"])
        .count()
        .fillna(0)
        .orderBy("minute")
    )


def session_stats(df):
    # intai o linie pe sesiune ...
    sessions = df.groupBy("user_session").agg(
        F.count("*").alias("events"),
        F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("views"),
        F.max(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("converted"),
        (F.max("event_time").cast("double") - F.min("event_time").cast("double")).alias("duration_s"),
        F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0)).alias("spent"),
    )
    # ... apoi un rezumat pe toate sesiunile
    return sessions.agg(
        F.count("*").alias("sessions"),
        F.round(F.avg("events"), 2).alias("avg_events_per_session"),
        F.round(F.avg("views"), 2).alias("avg_views_per_session"),
        F.round(F.avg("duration_s"), 1).alias("avg_duration_s"),
        F.round(F.avg("converted") * 100, 2).alias("conversion_rate"),
        F.round(F.sum("spent") / F.sum("converted"), 2).alias(
            "avg_order_value"
        ),
    )


def also_viewed(df):
    """
    Recomandari produs -> produs: doua produse sunt "inrudite" daca au fost vazute
    in aceeasi sesiune. Pentru fiecare produs pastram cele mai frecvente 5 perechi.
    """
    views = df.filter(F.col("event_type") == "view").select("user_session", "product_id").distinct()
    pairs = (
        views.alias("a")
        .join(views.alias("b"), "user_session")
        .filter(F.col("a.product_id") != F.col("b.product_id"))
        .groupBy(F.col("a.product_id").alias("product_id"), F.col("b.product_id").alias("also_viewed_id"))
        .agg(F.count("*").alias("sessions_together"))
    )
    rank = Window.partitionBy("product_id").orderBy(F.desc("sessions_together"), "also_viewed_id")
    info = df.groupBy("product_id").agg(
        F.first("category_code", ignorenulls=True).alias("category_code"),
        F.first("brand", ignorenulls=True).alias("brand"),
    )
    return (
        pairs.withColumn("rank", F.row_number().over(rank))
        .filter(F.col("rank") <= 5)
        .join(
            info.withColumnRenamed("product_id", "also_viewed_id")
            .withColumnRenamed("category_code", "also_viewed_category")
            .withColumnRenamed("brand", "also_viewed_brand"),
            "also_viewed_id",
        )
        .select(
            "product_id", "rank", "also_viewed_id", "also_viewed_category",
            "also_viewed_brand", "sessions_together",
        )
        .orderBy("product_id", "rank")
    )


def user_recommendations(df):
    """
    ALS (Alternating Least Squares) din Spark MLlib, varianta "implicit feedback":
    nu avem note date de useri, asa ca scorul unui user pentru un produs este
    suma actiunilor lui (view = 1, cart = 3, purchase = 5).
    Modelul invata din toti userii ce produse merg impreuna si recomanda
    fiecarui user produse pe care inca nu le-a vazut.
    """
    weight = F.create_map(*[x for k, v in WEIGHTS.items() for x in (F.lit(k), F.lit(v))])
    ratings = (
        df.withColumn("w", weight[F.col("event_type")])
        .groupBy("user_id", "product_id")
        .agg(F.sum("w").alias("score"))
        # ALS cere id-uri de tip int
        .select(F.col("user_id").cast("int"), F.col("product_id").cast("int"), "score")
        .cache()
    )
    if ratings.select("user_id").distinct().count() < 2:
        return None

    model = ALS(
        userCol="user_id", itemCol="product_id", ratingCol="score",
        implicitPrefs=True, rank=10, maxIter=10, regParam=0.1,
        coldStartStrategy="drop", seed=42,
    ).fit(ratings)

    # cerem mai multe, ca sa putem scoate produsele pe care userul le-a vazut deja
    recs = (
        model.recommendForAllUsers(RECS_PER_USER * 3)
        .select("user_id", F.posexplode("recommendations").alias("pos", "r"))
        .select("user_id", F.col("r.product_id").alias("product_id"), F.col("r.rating").alias("score"))
        .join(ratings.select("user_id", "product_id"), ["user_id", "product_id"], "left_anti")
    )
    rank = Window.partitionBy("user_id").orderBy(F.desc("score"))
    info = df.groupBy(F.col("product_id").cast("int").alias("product_id")).agg(
        F.first("category_code", ignorenulls=True).alias("category_code"),
        F.first("brand", ignorenulls=True).alias("brand"),
        F.round(F.avg("price"), 2).alias("price"),
    )
    result = (
        recs.withColumn("rank", F.row_number().over(rank))
        .filter(F.col("rank") <= RECS_PER_USER)
        .join(info, "product_id")
        .withColumn("score", F.round("score", 4))
        .select("user_id", "rank", "product_id", "category_code", "brand", "price", "score")
        .orderBy("user_id", "rank")
    )
    ratings.unpersist()
    return result


def user_segments(df):
    """
    Segmentarea userilor cu KMeans (Spark MLlib).
    1. Facem o linie pe user, cu cateva caracteristici (cate view-uri, cumparari, bani cheltuiti...).
    2. Le aducem la aceeasi scara (altfel "spent", care e in sute de lei, ar conta mai mult
       decat "purchases", care e 0-5).
    3. KMeans imparte userii in KMEANS_K grupuri de useri care se comporta asemanator.
    Returneaza 3 tabele: userii cu segmentul lor, rezumatul pe segmente si scorul
    silhouette pentru k = 2..6 (cu cat e mai aproape de 1, cu atat grupurile sunt mai clare).
    """
    is_type = lambda t: F.when(F.col("event_type") == t, 1).otherwise(0)
    users = (
        df.groupBy("user_id")
        .agg(
            F.countDistinct("user_session").alias("sessions"),
            F.sum(is_type("view")).alias("views"),
            F.sum(is_type("cart")).alias("carts"),
            F.sum(is_type("purchase")).alias("purchases"),
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0)), 2).alias("spent"),
            F.round(F.avg(F.when(F.col("event_type") == "view", F.col("price"))), 2).alias("avg_viewed_price"),
        )
        .fillna(0)
    )
    if users.count() < 10:
        return None

    # log1p (= log(1 + x)) micsoreaza valorile foarte mari, ca un singur user care a
    # cheltuit 4000 de lei sa nu "traga" tot grupul dupa el
    features = users
    for c in SEGMENT_FEATURES:
        features = features.withColumn(f"{c}_log", F.log1p(c))
    features = VectorAssembler(
        inputCols=[f"{c}_log" for c in SEGMENT_FEATURES], outputCol="raw_features"
    ).transform(features)
    features = (
        StandardScaler(inputCol="raw_features", outputCol="features", withMean=True)
        .fit(features)
        .transform(features)
        .cache()
    )

    # cat de bine se separa grupurile pentru diferite valori ale lui k (pentru grafic)
    evaluator = ClusteringEvaluator()
    silhouette = [
        (k, round(evaluator.evaluate(KMeans(k=k, seed=42).fit(features).transform(features)), 4))
        for k in range(2, 7)
    ]
    silhouette_df = df.sparkSession.createDataFrame(silhouette, ["k", "silhouette"])

    clustered = KMeans(k=KMEANS_K, seed=42).fit(features).transform(features)

    # KMeans numeroteaza grupurile la intamplare (0, 1, 2); le ordonam dupa cat cheltuie
    # in medie (si, la egalitate, dupa cate produse pun in cos), ca sa le putem da nume
    order = (
        clustered.groupBy("prediction").agg(F.avg("spent").alias("avg_spent"), F.avg("carts").alias("avg_carts"))
        .orderBy("avg_spent", "avg_carts")
        .collect()
    )
    names = SEGMENT_NAMES if KMEANS_K == len(SEGMENT_NAMES) else [f"segment {i + 1}" for i in range(KMEANS_K)]
    mapping = {row["prediction"]: (i, names[i]) for i, row in enumerate(order)}
    segment_id = F.create_map(*[x for p, (i, _) in mapping.items() for x in (F.lit(p), F.lit(i))])
    segment_name = F.create_map(*[x for p, (_, n) in mapping.items() for x in (F.lit(p), F.lit(n))])

    segments = clustered.select(
        "user_id",
        segment_id[F.col("prediction")].alias("segment"),
        segment_name[F.col("prediction")].alias("segment_name"),
        "sessions", *SEGMENT_FEATURES, "avg_viewed_price",
    )
    summary = (
        segments.groupBy("segment", "segment_name")
        .agg(
            F.count("*").alias("users"),
            F.round(F.avg("sessions"), 2).alias("avg_sessions"),
            *[F.round(F.avg(c), 2).alias(f"avg_{c}") for c in SEGMENT_FEATURES],
            F.round(F.avg("avg_viewed_price"), 2).alias("avg_viewed_price"),
        )
        .orderBy("segment")
    )
    features.unpersist()
    return segments.orderBy("user_id"), summary, silhouette_df


# ---------------------------------------------------------------- bucla

def run(spark):
    df = spark.read.parquet(CLEAN).cache()
    n = df.count()
    if n == 0:
        print("data/clean e gol, astept...", flush=True)
        return

    start = time.time()
    save(funnel(df), "funnel")
    save(top_products(df), "top_products")
    save(top_by(df, "category_code"), "top_categories")
    save(top_by(df, "brand"), "top_brands")
    save(activity_per_minute(df), "activity_per_minute")
    save(session_stats(df), "session_stats")
    save(also_viewed(df), "also_viewed")
    recs = user_recommendations(df)
    if recs is not None:
        save(recs, "user_recommendations")
    seg = user_segments(df)
    if seg is not None:
        save(seg[0], "user_segments")
        save(seg[1], "segment_summary")
        save(seg[2], "kmeans_silhouette")
    df.unpersist()
    print(f"[{datetime.now():%H:%M:%S}] {n} evenimente analizate in {time.time() - start:.0f}s", flush=True)


def main():
    spark = (
        SparkSession.builder.appName("analyze-events")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    # la fel ca clean.py (care sterge data/clean la pornire), pornim de la zero
    shutil.rmtree(RESULTS, ignore_errors=True)
    os.makedirs(RESULTS, exist_ok=True)

    while True:
        if has_data():
            try:
                run(spark)
            except Exception as e:  # un fisier scris chiar acum de clean.py etc.
                print(f"Eroare la analiza, reincerc la urmatoarea rulare: {e}", flush=True)
        else:
            print("Inca nu sunt date in data/clean, astept...", flush=True)
        if RUN_ONCE:
            break
        time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    main()