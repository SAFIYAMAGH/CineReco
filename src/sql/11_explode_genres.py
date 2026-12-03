from pyspark.sql import SparkSession
import sys

spark = SparkSession.builder \
    .appName("CineReco-GenreExplosion") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-latest-small"

input_path = f"/opt/cinereco/data/processed/{dataset}/"
output_path = f"/opt/cinereco/results/sql/{dataset}/"

# 1. CHARGEMENT DES FILMS ENRICHIS

movies = spark.read.parquet(
    input_path + "movies_enriched"
)

movies.createOrReplaceTempView("movies_enriched")

print("\n===== FILMS AVANT EXPLODE =====")

movies.show(10, truncate=False)

# 2. TRANSFORMATION DES GENRES EN TABLEAUX

movies_arrays = spark.sql("""
    SELECT
        movieId,
        title_clean,
        release_year,
        decade,
        SPLIT(genres, '[|]') AS genres_array
    FROM movies_enriched
""")

print("\n===== TRANSFORMATION SPLIT =====")

movies_arrays.show(10, truncate=False)

movies_arrays.createOrReplaceTempView("movies_arrays")

# 3. ECLATEMENT DES GENRES

movie_genres = spark.sql("""
    SELECT DISTINCT
        movieId,
        title_clean,
        release_year,
        decade,
        TRIM(genre) AS genre
    FROM movies_arrays
    LATERAL VIEW EXPLODE(genres_array) g AS genre
    WHERE TRIM(genre) <> ''
""").cache()

movie_genres.createOrReplaceTempView("movie_genres")

print("\n===== RESULTAT EXPLODE =====")

movie_genres.orderBy(
    "movieId", "genre"
).show(30, truncate=False)

# 4. VERIFICATION AVEC TOY STORY

print("\n===== EXEMPLE TOY STORY =====")

spark.sql("""
    SELECT *
    FROM movie_genres
    WHERE movieId = 1
    ORDER BY genre
""").show(truncate=False)

# 5. STATISTIQUES GENERALES

print("\n===== STATISTIQUES DES GENRES =====")

statistics = spark.sql("""
    SELECT
        COUNT(*) AS associations_film_genre,

        COUNT(DISTINCT movieId)
            AS total_films,

        COUNT(DISTINCT CASE
            WHEN genre <> '(no genres listed)'
            THEN genre
        END) AS nombre_genres,

        COUNT(DISTINCT CASE
            WHEN genre = '(no genres listed)'
            THEN movieId
        END) AS films_sans_genre

    FROM movie_genres
""")

statistics.show(truncate=False)

# 6. DISTRIBUTION DES FILMS PAR GENRE

print("\n===== DISTRIBUTION PAR GENRE =====")

distribution = spark.sql("""
    WITH catalog AS (
        SELECT COUNT(*) AS total_films
        FROM movies_enriched
    )

    SELECT
        g.genre,

        COUNT(DISTINCT g.movieId)
            AS nombre_films,

        ROUND(
            100.0 * COUNT(DISTINCT g.movieId)
            / c.total_films,
            2
        ) AS pourcentage_catalogue

    FROM movie_genres g
    CROSS JOIN catalog c

    GROUP BY g.genre, c.total_films

    ORDER BY nombre_films DESC, genre ASC
""")

distribution.show(30, truncate=False)

# 7. NOMBRE DE GENRES PAR FILM

genres_per_movie = spark.sql("""
    SELECT
        movieId,

        SUM(
            CASE
                WHEN genre = '(no genres listed)'
                THEN 0
                ELSE 1
            END
        ) AS nombre_genres

    FROM movie_genres
    GROUP BY movieId
""")

genres_per_movie.createOrReplaceTempView(
    "genres_per_movie"
)

print("\n===== NOMBRE DE GENRES PAR FILM =====")

genre_counts = spark.sql("""
    SELECT
        nombre_genres,
        COUNT(*) AS nombre_films,

        ROUND(
            100.0 * COUNT(*)
            / SUM(COUNT(*)) OVER (),
            2
        ) AS pourcentage

    FROM genres_per_movie
    GROUP BY nombre_genres
    ORDER BY nombre_genres
""")

genre_counts.show(30, truncate=False)

# 8. STATISTIQUES MULTI-GENRES

print("\n===== STATISTIQUES MULTI-GENRES =====")

multi_genre = spark.sql("""
    SELECT
        SUM(CASE WHEN nombre_genres = 0
            THEN 1 ELSE 0 END) AS films_sans_genre,

        SUM(CASE WHEN nombre_genres = 1
            THEN 1 ELSE 0 END) AS films_mono_genre,

        SUM(CASE WHEN nombre_genres > 1
            THEN 1 ELSE 0 END) AS films_multi_genres,

        ROUND(AVG(nombre_genres), 2)
            AS moyenne_genres_par_film,

        MAX(nombre_genres)
            AS maximum_genres

    FROM genres_per_movie
""")

multi_genre.show(truncate=False)

# 9. VALIDATION

print("\n===== VALIDATION EXPLODE =====")

original = movies.count()

preserved = movie_genres.select(
    "movieId"
).distinct().count()

associations = movie_genres.count()

unique_associations = movie_genres.select(
    "movieId", "genre"
).distinct().count()

print("Films originaux :", original)
print("Films conserves :", preserved)
print("Associations film-genre :", associations)
print("Associations uniques :", unique_associations)

assert original == preserved
assert associations == unique_associations

print("Aucune perte de films : OK")
print("Aucune association dupliquee : OK")

# 10. SAUVEGARDE PARQUET

destination = input_path + "movie_genres"

movie_genres.write \
    .mode("overwrite") \
    .parquet(destination)

print("\nTable sauvegardee :", destination)

# 11. SAUVEGARDE DES RESULTATS CSV

print("\n===== SAUVEGARDE DES RESULTATS =====")

results = {
    "genre_statistics": statistics,
    "genre_distribution": distribution,
    "genre_count_distribution": genre_counts,
    "genre_multilabel_statistics": multi_genre
}

for name, df in results.items():

    destination = output_path + name

    df.coalesce(1).write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(destination)

    print(f"Resultat sauvegarde : {destination}")

movie_genres.unpersist()

print("\n===== EXPLODE DES GENRES TERMINE =====")

spark.stop()
