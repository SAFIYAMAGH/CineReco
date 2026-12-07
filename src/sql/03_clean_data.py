
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys

# ==========================================
# 1. INITIALISATION DE SPARK
# ==========================================

spark = SparkSession.builder \
    .appName("CineReco-DataCleaning") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-latest-small"

input_path = f"/opt/cinereco/data/raw/{dataset}/"
output_path = f"/opt/cinereco/data/processed/{dataset}/"

# ==========================================
# 2. CHARGEMENT DES DONNEES
# ==========================================

schemas = {
    "ratings": "userId INT, movieId INT, rating DOUBLE, timestamp LONG",
    "movies": "movieId INT, title STRING, genres STRING",
    "tags": "userId INT, movieId INT, tag STRING, timestamp LONG",
    "links": "movieId INT, imdbId STRING, tmdbId INT"
}

tables = {}

for name, schema in schemas.items():

    tables[name] = spark.read \
        .option("header", True) \
        .option("enforceSchema", False) \
        .schema(schema) \
        .option("escape", chr(34)).csv(input_path + name + ".csv")

# ==========================================
# 3. NETTOYAGE DES FILMS
# ==========================================

movies = tables["movies"] \
    .dropDuplicates() \
    .filter(
        (F.col("movieId") > 0) &
        F.col("title").isNotNull() &
        (F.trim(F.col("title")) != "")
    )

movies = movies.withColumn(
    "genres",
    F.when(
        F.col("genres").isNull() |
        (F.trim(F.col("genres")) == ""),
        "(no genres listed)"
    ).otherwise(F.col("genres"))
)

# ==========================================
# 4. NETTOYAGE DES NOTES
# ==========================================

ratings = tables["ratings"] \
    .dropDuplicates() \
    .filter(
        (F.col("userId") > 0) &
        (F.col("movieId") > 0) &
        F.col("rating").isNotNull() &
        (~F.isnan("rating")) &
        F.col("rating").between(0.5, 5.0) &
        ((F.col("rating") * 2) ==
         F.floor(F.col("rating") * 2)) &
        (F.col("timestamp") > 0) &
        (F.col("timestamp") <= F.unix_timestamp())
    )

# Conserver les notes associees a des films existants

ratings = ratings.join(
    movies.select("movieId"),
    on="movieId",
    how="left_semi"
)

ratings = ratings.select(
    "userId", "movieId", "rating", "timestamp"
)

# ==========================================
# 5. NETTOYAGE DES TAGS
# ==========================================

tags = tables["tags"] \
    .dropDuplicates() \
    .filter(
        (F.col("userId") > 0) &
        (F.col("movieId") > 0) &
        F.col("tag").isNotNull() &
        (F.trim(F.col("tag")) != "") &
        (F.col("timestamp") > 0) &
        (F.col("timestamp") <= F.unix_timestamp())
    )

tags = tags.join(
    movies.select("movieId"),
    on="movieId",
    how="left_semi"
)

tags = tags.select(
    "userId", "movieId", "tag", "timestamp"
)

# ==========================================
# 6. NETTOYAGE DES LIENS
# ==========================================

links = tables["links"] \
    .dropDuplicates() \
    .filter(F.col("movieId") > 0)

links = links.join(
    movies.select("movieId"),
    on="movieId",
    how="left_semi"
)

# Les identifiants TMDB manquants sont conserves

# ==========================================
# 7. VALIDATION DES CLES
# ==========================================

def verify_unique(df, keys, name):

    conflicts = df.groupBy(*keys) \
        .count() \
        .filter(F.col("count") > 1)

    if conflicts.limit(1).count() > 0:
        conflicts.show(10)
        raise ValueError(
            f"Cles dupliquees dans {name}"
        )

verify_unique(movies, ["movieId"], "movies")
verify_unique(links, ["movieId"], "links")
verify_unique(ratings, ["userId", "movieId"], "ratings")

# ==========================================
# 8. BILAN DU NETTOYAGE
# ==========================================

clean_tables = {
    "ratings": ratings,
    "movies": movies,
    "tags": tags,
    "links": links
}

print("\n===== BILAN DU NETTOYAGE =====")

for name, df in clean_tables.items():

    before = tables[name].count()
    after = df.count()

    print(f"\nTable : {name}")
    print(f"Avant nettoyage : {before}")
    print(f"Apres nettoyage : {after}")
    print(f"Lignes supprimees : {before - after}")

# ==========================================
# 9. SAUVEGARDE DES DONNEES NETTOYEES
# ==========================================

print("\n===== SAUVEGARDE PARQUET =====")

for name, df in clean_tables.items():

    destination = output_path + name

    df.write \
        .mode("overwrite") \
        .parquet(destination)

    print(f"{name} sauvegardee dans {destination}")

print("\n===== NETTOYAGE TERMINE =====")

spark.stop()

