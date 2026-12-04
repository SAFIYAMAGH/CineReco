from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel
import sys

spark = SparkSession.builder \
    .appName("CineReco-TagGenomeAnalysis") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-25m"

processed = f"/opt/cinereco/data/processed/{dataset}/"
results = f"/opt/cinereco/results/sql/{dataset}/"

# 1. Chargement des tables Parquet

scores = spark.read.parquet(processed + "genome_scores")
tags = spark.read.parquet(processed + "genome_tags")
movies = spark.read.parquet(processed + "movies_enriched")
ratings = spark.read.parquet(processed + "ratings")

scores.persist(StorageLevel.MEMORY_AND_DISK)

scores.createOrReplaceTempView("genome_scores")
tags.createOrReplaceTempView("genome_tags")
movies.createOrReplaceTempView("movies")
ratings.createOrReplaceTempView("ratings")

total_scores = scores.count()
total_tags = tags.count()
covered_movies = scores.select("movieId").distinct().count()

# 2. Distribution des scores de pertinence

distribution = spark.sql("""
    WITH intervals AS (
        SELECT
            LEAST(9, CAST(FLOOR(relevance * 10) AS INT)) AS bin
        FROM genome_scores
    )
    SELECT
        bin,
        ROUND(bin / 10.0, 1) AS borne_inf,
        ROUND((bin + 1) / 10.0, 1) AS borne_sup,
        COUNT(*) AS nombre_scores,
        ROUND(
            COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (),
            4
        ) AS pourcentage
    FROM intervals
    GROUP BY bin
    ORDER BY bin
""")

print("\n===== DISTRIBUTION DES SCORES =====")
distribution.show(10, truncate=False)

# 3. Pertinence moyenne par tag

tag_relevance = spark.sql("""
    SELECT
        t.tagId,
        t.tag,
        COUNT(*) AS nombre_films,
        ROUND(AVG(s.relevance), 6) AS pertinence_moyenne,
        ROUND(MAX(s.relevance), 6) AS pertinence_maximale,
        SUM(
            CASE WHEN s.relevance >= 0.8 THEN 1 ELSE 0 END
        ) AS films_score_08,
        SUM(
            CASE WHEN s.relevance >= 0.9 THEN 1 ELSE 0 END
        ) AS films_score_09
    FROM genome_scores s
    JOIN genome_tags t ON s.tagId = t.tagId
    GROUP BY t.tagId, t.tag
    ORDER BY pertinence_moyenne DESC, t.tagId
""")

tag_top30 = tag_relevance.limit(30)

print("\n===== TOP 30 TAGS PAR PERTINENCE =====")
tag_top30.show(30, truncate=False)

# 4. Top 10 tags de films connus

movie_top_tags = spark.sql("""
    WITH ranked_tags AS (
        SELECT
            s.movieId,
            m.title_clean,
            t.tagId,
            t.tag,
            s.relevance,
            ROW_NUMBER() OVER (
                PARTITION BY s.movieId
                ORDER BY s.relevance DESC, s.tagId
            ) AS rang
        FROM genome_scores s
        JOIN genome_tags t ON s.tagId = t.tagId
        JOIN movies m ON s.movieId = m.movieId
        WHERE s.movieId IN (1, 2571, 318, 296, 79132)
    )
    SELECT
        movieId,
        title_clean,
        tagId,
        tag,
        ROUND(relevance, 6) AS relevance,
        rang
    FROM ranked_tags
    WHERE rang <= 10
    ORDER BY movieId, rang
""")

print("\n===== TOP 10 TAGS PAR FILM =====")
movie_top_tags.show(50, truncate=False)

# 5. Couverture des evaluations

genome_movies = scores.select("movieId").distinct()
genome_movies.createOrReplaceTempView("genome_movies")

ratings_coverage = spark.sql("""
    WITH counts AS (
        SELECT
            CASE
                WHEN g.movieId IS NOT NULL THEN 'Avec Genome'
                ELSE 'Sans Genome'
            END AS profil,
            COUNT(*) AS nombre_notes,
            COUNT(DISTINCT r.movieId) AS films_notes
        FROM ratings r
        LEFT JOIN genome_movies g
            ON r.movieId = g.movieId
        GROUP BY 1
    )
    SELECT *,
        ROUND(
            nombre_notes * 100.0 /
            SUM(nombre_notes) OVER (),
            2
        ) AS pourcentage_notes
    FROM counts
    ORDER BY profil
""")

print("\n===== COUVERTURE DES EVALUATIONS =====")
ratings_coverage.show(truncate=False)

# 6. Creation des vecteurs pour SparkML

vectors = spark.sql("""
    SELECT
        movieId,
        TRANSFORM(
            SORT_ARRAY(
                COLLECT_LIST(
                    NAMED_STRUCT(
                        'tagId', tagId,
                        'relevance', relevance
                    )
                )
            ),
            x -> x.relevance
        ) AS genome_features
    FROM genome_scores
    GROUP BY movieId
""")

vectors.persist(StorageLevel.MEMORY_AND_DISK)

print("\n===== VALIDATION DES VECTEURS =====")

vector_stats = vectors.select(
    F.size("genome_features").alias("dimension")
).agg(
    F.count("*").alias("nombre_vecteurs"),
    F.min("dimension").alias("dimension_min"),
    F.max("dimension").alias("dimension_max")
)

vector_stats.show(truncate=False)

v = vector_stats.first()

assert v["nombre_vecteurs"] == covered_movies
assert v["dimension_min"] == total_tags
assert v["dimension_max"] == total_tags

# Verification des totaux

assert distribution.agg(
    F.sum("nombre_scores")
).first()[0] == total_scores

assert tag_relevance.count() == total_tags

assert ratings_coverage.agg(
    F.sum("nombre_notes")
).first()[0] == ratings.count()

# 7. Sauvegarde Parquet

vectors.write.mode("overwrite") \
    .parquet(processed + "genome_vectors")

print("\nTable sauvegardee :")
print(processed + "genome_vectors")

# 8. Sauvegarde des resultats CSV

outputs = {
    "genome_score_distribution": distribution,
    "genome_tag_relevance": tag_relevance,
    "genome_top30_tags": tag_top30,
    "genome_movie_top_tags": movie_top_tags,
    "genome_ratings_coverage": ratings_coverage,
    "genome_vector_statistics": vector_stats
}

print("\n===== SAUVEGARDE DES RESULTATS =====")

for name, df in outputs.items():
    df.coalesce(1).write.mode("overwrite") \
        .option("header", True) \
        .csv(results + name)

    print("Resultat sauvegarde :", results + name)

print("\n===== VALIDATION GENOME =====")
print("Distribution des scores : OK")
print("Couverture des evaluations : OK")
print("Dimensions des vecteurs : OK")

print("\n===== ANALYSE TAG GENOME TERMINEE =====")

vectors.unpersist()
scores.unpersist()
spark.stop()
