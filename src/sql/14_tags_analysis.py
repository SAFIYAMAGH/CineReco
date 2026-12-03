from pyspark.sql import SparkSession
import sys

spark = SparkSession.builder \
    .appName("CineReco-TagsAnalysis") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-latest-small"

input_path = f"/opt/cinereco/data/processed/{dataset}/"
output_path = f"/opt/cinereco/results/sql/{dataset}/"

# 1. CHARGEMENT DES DONNEES

for name in ["tags", "movies_enriched", "movie_genres"]:
    spark.read.parquet(
        input_path + name
    ).createOrReplaceTempView(name)

# 2. NORMALISATION DES TAGS

normalized = spark.sql("""
    SELECT
        userId,
        movieId,
        tag AS tag_original,
        LOWER(TRIM(tag)) AS tag_normalise,
        timestamp
    FROM tags
""").cache()

normalized.createOrReplaceTempView("normalized_tags")

print("\n===== NORMALISATION DES TAGS =====")

normalized.show(20, truncate=False)

# 3. STATISTIQUES GENERALES

print("\n===== STATISTIQUES DES TAGS =====")

statistics = spark.sql("""
    SELECT
        COUNT(*) AS total_tags,

        COUNT(DISTINCT tag_original)
            AS tags_distincts_originaux,

        COUNT(DISTINCT tag_normalise)
            AS tags_distincts_normalises,

        COUNT(DISTINCT userId)
            AS utilisateurs_avec_tags,

        COUNT(DISTINCT movieId)
            AS films_avec_tags

    FROM normalized_tags
""")

statistics.show(truncate=False)

# 4. FREQUENCE DES TAGS

frequency = spark.sql("""
    SELECT
        tag_normalise,

        COUNT(*) AS occurrences,

        COUNT(DISTINCT movieId)
            AS nombre_films,

        COUNT(DISTINCT userId)
            AS nombre_utilisateurs

    FROM normalized_tags

    GROUP BY tag_normalise

    ORDER BY occurrences DESC, tag_normalise ASC
""").cache()

frequency.createOrReplaceTempView("tag_frequency")

print("\n===== TOP 30 TAGS =====")

top_tags = frequency.limit(30)

top_tags.show(30, truncate=False)

# 5. NOMBRE DE TAGS PAR FILM

movie_tags = spark.sql("""
    WITH aggregated AS (
        SELECT
            movieId,
            COUNT(*) AS nombre_tags,

            COUNT(DISTINCT tag_normalise)
                AS tags_distincts,

            COUNT(DISTINCT userId)
                AS utilisateurs

        FROM normalized_tags
        GROUP BY movieId
    )

    SELECT
        m.movieId,
        m.title_clean,
        m.release_year,

        COALESCE(a.nombre_tags, 0)
            AS nombre_tags,

        COALESCE(a.tags_distincts, 0)
            AS tags_distincts,

        COALESCE(a.utilisateurs, 0)
            AS utilisateurs

    FROM movies_enriched m

    LEFT JOIN aggregated a
        ON m.movieId = a.movieId
""").cache()

movie_tags.createOrReplaceTempView("movie_tags")

print("\n===== TOP 20 FILMS AVEC TAGS =====")

top_movies = spark.sql("""
    SELECT *
    FROM movie_tags
    WHERE nombre_tags > 0
    ORDER BY nombre_tags DESC, movieId ASC
    LIMIT 20
""")

top_movies.show(20, truncate=False)

# 6. COUVERTURE DU CATALOGUE

print("\n===== COUVERTURE DES TAGS =====")

coverage = spark.sql("""
    SELECT
        COUNT(*) AS total_films,

        SUM(CASE WHEN nombre_tags > 0
            THEN 1 ELSE 0 END) AS films_avec_tags,

        SUM(CASE WHEN nombre_tags = 0
            THEN 1 ELSE 0 END) AS films_sans_tags,

        ROUND(
            100.0 * SUM(
                CASE WHEN nombre_tags > 0
                THEN 1 ELSE 0 END
            ) / COUNT(*),
            2
        ) AS taux_couverture

    FROM movie_tags
""")

coverage.show(truncate=False)

# 7. TAGS PAR GENRE

print("\n===== TOP 5 TAGS PAR GENRE =====")

genre_tags = spark.sql("""
    WITH aggregated AS (
        SELECT
            g.genre,
            t.tag_normalise,
            COUNT(*) AS occurrences,

            COUNT(DISTINCT t.movieId)
                AS nombre_films

        FROM normalized_tags t

        JOIN movie_genres g
            ON t.movieId = g.movieId

        WHERE g.genre <> '(no genres listed)'

        GROUP BY g.genre, t.tag_normalise
    ),

    ranked AS (
        SELECT
            *,

            ROW_NUMBER() OVER (
                PARTITION BY genre
                ORDER BY
                    occurrences DESC,
                    nombre_films DESC,
                    tag_normalise ASC
            ) AS rang

        FROM aggregated
    )

    SELECT *
    FROM ranked
    WHERE rang <= 5
    ORDER BY genre, rang
""")

genre_tags.show(100, truncate=False)

# 8. ACTIVITE DES UTILISATEURS

print("\n===== TOP 10 UTILISATEURS ACTIFS EN TAGS =====")

user_tags = spark.sql("""
    SELECT
        userId,

        COUNT(*) AS nombre_tags,

        COUNT(DISTINCT tag_normalise)
            AS tags_distincts,

        COUNT(DISTINCT movieId)
            AS films_annotes

    FROM normalized_tags
    GROUP BY userId

    ORDER BY nombre_tags DESC, userId ASC
""")

user_tags.show(10, truncate=False)

# 9. VALIDATION

print("\n===== VALIDATION DES TAGS =====")

original = spark.table("tags").count()
after = normalized.count()

frequency_total = spark.sql("""
    SELECT SUM(occurrences) AS total
    FROM tag_frequency
""").first()["total"]

movies_total = spark.sql("""
    SELECT SUM(nombre_tags) AS total
    FROM movie_tags
""").first()["total"]

catalog_count = spark.table("movies_enriched").count()

print("Tags originaux :", original)
print("Tags apres normalisation :", after)
print("Somme des frequences :", frequency_total)
print("Somme des tags par film :", movies_total)
print("Films conserves :", movie_tags.count())

assert original == after == frequency_total == movies_total
assert movie_tags.count() == catalog_count

print("Coherence des tags : OK")

# 10. SAUVEGARDE PARQUET

normalized.write \
    .mode("overwrite") \
    .parquet(input_path + "tags_normalized")

# 11. SAUVEGARDE DES RESULTATS CSV

print("\n===== SAUVEGARDE DES RESULTATS =====")

results = {
    "tag_statistics": statistics,
    "tag_frequency": frequency,
    "tag_top30": top_tags,
    "tag_movie_details": movie_tags,
    "tag_top20_movies": top_movies,
    "tag_coverage": coverage,
    "tag_top5_by_genre": genre_tags,
    "tag_user_activity": user_tags
}

for name, df in results.items():

    destination = output_path + name

    df.coalesce(1).write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(destination)

    print(f"Resultat sauvegarde : {destination}")

normalized.unpersist()
frequency.unpersist()
movie_tags.unpersist()

print("\n===== ANALYSE DES TAGS TERMINEE =====")

spark.stop()
