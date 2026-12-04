from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, StringType, DoubleType
)
from pyspark import StorageLevel
import sys

spark = SparkSession.builder \
    .appName("CineReco-TagGenomePreparation") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-25m"

raw = f"/opt/cinereco/data/raw/{dataset}/"
processed = f"/opt/cinereco/data/processed/{dataset}/"
results = f"/opt/cinereco/results/sql/{dataset}/"

# 1. Schemas explicites

scores_schema = StructType([
    StructField("movieId", IntegerType(), True),
    StructField("tagId", IntegerType(), True),
    StructField("relevance", DoubleType(), True)
])

tags_schema = StructType([
    StructField("tagId", IntegerType(), True),
    StructField("tag", StringType(), True)
])

# 2. Chargement des fichiers CSV

scores = spark.read \
    .option("header", True) \
    .option("escape", chr(34)) \
    .option("mode", "FAILFAST") \
    .schema(scores_schema) \
    .csv(raw + "genome-scores.csv")

genome_tags = spark.read \
    .option("header", True) \
    .option("escape", chr(34)) \
    .option("mode", "FAILFAST") \
    .schema(tags_schema) \
    .csv(raw + "genome-tags.csv")

movies = spark.read.parquet(processed + "movies")

scores.persist(StorageLevel.MEMORY_AND_DISK)

print("\n===== CHARGEMENT DU TAG GENOME =====")

scores.printSchema()
scores.show(10, truncate=False)

genome_tags.printSchema()
genome_tags.show(10, truncate=False)

# 3. Statistiques SparkSQL

scores.createOrReplaceTempView("genome_scores")
genome_tags.createOrReplaceTempView("genome_tags")
movies.createOrReplaceTempView("movies")

stats = spark.sql("""
    SELECT
        COUNT(*) AS total_scores,
        COUNT(DISTINCT movieId) AS films_couverts,
        COUNT(DISTINCT tagId) AS tags_utilises,
        MIN(relevance) AS score_minimal,
        MAX(relevance) AS score_maximal,
        ROUND(AVG(relevance), 6) AS score_moyen
    FROM genome_scores
""")

print("\n===== STATISTIQUES DU GENOME =====")
stats.show(truncate=False)

s = stats.first()
total_scores = s["total_scores"]
total_movies = movies.count()
covered_movies = s["films_couverts"]
total_tags = genome_tags.count()

# 4. Controle qualite

invalid_scores = scores.filter(
    F.col("movieId").isNull() |
    F.col("tagId").isNull() |
    F.col("relevance").isNull() |
    F.isnan("relevance") |
    (F.col("movieId") <= 0) |
    (F.col("tagId") <= 0) |
    (F.col("relevance") < 0) |
    (F.col("relevance") > 1)
).count()

invalid_tags = genome_tags.filter(
    F.col("tagId").isNull() |
    (F.col("tagId") <= 0) |
    F.col("tag").isNull() |
    (F.trim(F.col("tag")) == "")
).count()

duplicate_tags = total_tags - \
    genome_tags.select("tagId").distinct().count()

duplicate_pairs = total_scores - \
    scores.select("movieId", "tagId").distinct().count()

orphan_movies = scores.select("movieId").distinct() \
    .join(movies.select("movieId"), "movieId", "left_anti") \
    .count()

orphan_tags = scores.select("tagId").distinct() \
    .join(genome_tags.select("tagId"), "tagId", "left_anti") \
    .count()

print("\n===== CONTROLE QUALITE =====")
print("Scores invalides :", invalid_scores)
print("Tags invalides :", invalid_tags)
print("Identifiants tag dupliques :", duplicate_tags)
print("Couples film-tag dupliques :", duplicate_pairs)
print("Films orphelins :", orphan_movies)
print("Tags orphelins :", orphan_tags)

assert invalid_scores == 0, "Scores invalides"
assert invalid_tags == 0, "Tags invalides"
assert duplicate_tags == 0, "Tags dupliques"
assert duplicate_pairs == 0, "Couples film-tag dupliques"
assert orphan_movies == 0, "Films orphelins"
assert orphan_tags == 0, "Tags orphelins"

# 5. Verification de la matrice film-tag

matrix_stats = spark.sql("""
    SELECT
        movieId,
        COUNT(*) AS nombre_scores,
        COUNT(DISTINCT tagId) AS nombre_tags
    FROM genome_scores
    GROUP BY movieId
""")

incomplete_movies = matrix_stats.filter(
    (F.col("nombre_scores") != total_tags) |
    (F.col("nombre_tags") != total_tags)
).count()

print("\n===== VALIDATION DE LA MATRICE =====")
print("Nombre de films couverts :", covered_movies)
print("Nombre de tags standardises :", total_tags)
print("Nombre reel de scores :", total_scores)
print("Nombre theorique de scores :", covered_movies * total_tags)
print("Films avec vecteur incomplet :", incomplete_movies)

assert incomplete_movies == 0, "Vecteurs incomplets"
assert total_scores == covered_movies * total_tags

if dataset == "ml-25m":
    assert total_scores == 15584448
    assert total_tags == 1128
    assert covered_movies == 13816

# 6. Couverture du catalogue

coverage = spark.createDataFrame([
    (
        total_movies,
        covered_movies,
        total_movies - covered_movies,
        round(100.0 * covered_movies / total_movies, 2)
    )
], [
    "total_films",
    "films_avec_genome",
    "films_sans_genome",
    "taux_couverture"
])

print("\n===== COUVERTURE DU CATALOGUE =====")
coverage.show(truncate=False)

# 7. Sauvegarde Parquet

scores.write.mode("overwrite") \
    .parquet(processed + "genome_scores")

genome_tags.write.mode("overwrite") \
    .parquet(processed + "genome_tags")

# 8. Sauvegarde des statistiques CSV

stats.coalesce(1).write.mode("overwrite") \
    .option("header", True) \
    .csv(results + "genome_statistics")

coverage.coalesce(1).write.mode("overwrite") \
    .option("header", True) \
    .csv(results + "genome_coverage")

print("\n===== VALIDATION TAG GENOME =====")
print("Controle qualite : OK")
print("Matrice film-tag : OK")
print("Tables Parquet sauvegardees :")
print(processed + "genome_scores")
print(processed + "genome_tags")

print("\n===== PREPARATION TAG GENOME TERMINEE =====")

scores.unpersist()
spark.stop()
