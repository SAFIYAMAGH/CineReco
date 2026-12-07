from pyspark.sql import SparkSession
import sys

spark = SparkSession.builder \
    .appName("CineReco-BestMoviesByGenre") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-latest-small"

min_votes = int(sys.argv[2]) if len(sys.argv) > 2 else 20

if min_votes < 1:
    raise ValueError("Le minimum de votes doit etre positif")

input_path = f"/opt/cinereco/data/processed/{dataset}/"
output_path = f"/opt/cinereco/results/sql/{dataset}/"

# ==========================================
# 1. CHARGEMENT DES DONNEES
# ==========================================

ratings = spark.read.parquet(input_path + "ratings")

movie_genres = spark.read.parquet(
    input_path + "movie_genres"
)

ratings.createOrReplaceTempView("ratings")
movie_genres.createOrReplaceTempView("movie_genres")

print("Minimum de votes :", min_votes)

# ==========================================
# 2. STATISTIQUES PAR FILM
# ==========================================

movie_stats = spark.sql("""
    SELECT
        movieId,
        COUNT(*) AS nombre_notes,
        AVG(rating) AS moyenne_exacte,
        STDDEV_POP(rating) AS ecart_type
    FROM ratings
    GROUP BY movieId
""").cache()

movie_stats.createOrReplaceTempView("movie_stats")

# ==========================================
# 3. JOINTURE FILMS ET GENRES
# ==========================================

genre_movies = spark.sql(f"""
    SELECT
        g.genre,
        g.movieId,
        g.title_clean,
        g.release_year,
        g.decade,
        COALESCE(s.nombre_notes, 0) AS nombre_notes,
        s.moyenne_exacte,
        s.ecart_type,

        CASE
            WHEN s.nombre_notes >= {min_votes}
            THEN 1
            ELSE 0
        END AS eligible

    FROM movie_genres g

    LEFT JOIN movie_stats s
        ON g.movieId = s.movieId

    WHERE g.genre <> '(no genres listed)'
""").cache()

genre_movies.createOrReplaceTempView("genre_movies")

# ==========================================
# 4. COUVERTURE DES GENRES
# ==========================================

print("\n===== COUVERTURE DES GENRES =====")

coverage = spark.sql("""
    SELECT
        genre,
        COUNT(*) AS nombre_films,
        SUM(eligible) AS films_eligibles,
        COUNT(*) - SUM(eligible) AS films_non_eligibles,

        ROUND(
            100.0 * SUM(eligible) / COUNT(*),
            2
        ) AS taux_eligibilite

    FROM genre_movies
    GROUP BY genre
    ORDER BY films_eligibles DESC, genre ASC
""")

coverage.show(30, truncate=False)

# ==========================================
# 5. CLASSEMENT PAR GENRE
# ==========================================

ranking = spark.sql("""
    SELECT
        genre,
        movieId,
        title_clean,
        release_year,
        decade,
        nombre_notes,

        ROUND(moyenne_exacte, 4)
            AS note_moyenne,

        ROUND(ecart_type, 4)
            AS ecart_type,

        ROW_NUMBER() OVER (
            PARTITION BY genre
            ORDER BY
                moyenne_exacte DESC,
                nombre_notes DESC,
                movieId ASC
        ) AS rang,

        DENSE_RANK() OVER (
            PARTITION BY genre
            ORDER BY moyenne_exacte DESC
        ) AS rang_note

    FROM genre_movies
    WHERE eligible = 1
""").cache()

ranking.createOrReplaceTempView("genre_ranking")

# ==========================================
# 6. TOP 10 PAR GENRE
# ==========================================

print("\n===== TOP 10 FILMS PAR GENRE =====")

top10 = spark.sql("""
    SELECT *
    FROM genre_ranking
    WHERE rang <= 10
    ORDER BY genre, rang
""")

top10.show(200, truncate=False)

# ==========================================
# 7. MEILLEUR FILM DE CHAQUE GENRE
# ==========================================

print("\n===== MEILLEUR FILM PAR GENRE =====")

best = spark.sql("""
    SELECT
        genre,
        movieId,
        title_clean,
        release_year,
        nombre_notes,
        note_moyenne
    FROM genre_ranking
    WHERE rang = 1
    ORDER BY genre
""")

best.show(30, truncate=False)

# ==========================================
# 8. EXEMPLE DETAILLE DU GENRE ACTION
# ==========================================

print("\n===== TOP 10 ACTION =====")

spark.sql("""
    SELECT
        rang,
        rang_note,
        title_clean,
        release_year,
        nombre_notes,
        note_moyenne
    FROM genre_ranking
    WHERE genre = 'Action'
      AND rang <= 10
    ORDER BY rang
""").show(10, truncate=False)

# ==========================================
# 9. STATISTIQUES DES CLASSEMENTS
# ==========================================

print("\n===== STATISTIQUES DES CLASSEMENTS =====")

statistics = spark.sql("""
    SELECT
        genre,

        COUNT(*) AS films_classes,

        ROUND(AVG(note_moyenne), 4)
            AS moyenne_des_films_eligibles,

        MAX(note_moyenne)
            AS meilleure_note,

        SUM(nombre_notes)
            AS total_votes_films_eligibles

    FROM genre_ranking
    GROUP BY genre
    ORDER BY meilleure_note DESC, genre ASC
""")

statistics.show(30, truncate=False)

# ==========================================
# 10. VALIDATION DES CLASSEMENTS
# ==========================================

print("\n===== VALIDATION DES CLASSEMENTS =====")

total_genres = genre_movies.select(
    "genre"
).distinct().count()

ranked_genres = ranking.select(
    "genre"
).distinct().count()

total_top10 = top10.count()
total_best = best.count()

invalid = ranking.filter(
    f"nombre_notes < {min_votes}"
).count()

duplicates = top10.groupBy(
    "genre", "rang"
).count().filter("count > 1").count()

invalid_sizes = top10.groupBy(
    "genre"
).count().filter("count > 10").count()

print("Genres du catalogue :", total_genres)
print("Genres avec classement :", ranked_genres)
print("Films dans les Top 10 :", total_top10)
print("Meilleurs films :", total_best)
print("Films sous le minimum de votes :", invalid)
print("Rangs dupliques :", duplicates)

assert total_best == ranked_genres
assert invalid == 0
assert duplicates == 0
assert invalid_sizes == 0

print("Validation des classements : OK")

# ==========================================
# 11. SAUVEGARDE DES RESULTATS
# ==========================================

print("\n===== SAUVEGARDE DES RESULTATS =====")

results = {
    "genre_ranking_coverage": coverage,
    "genre_movie_ranking": ranking.orderBy("genre", "rang"),
    "genre_top10_movies": top10,
    "genre_best_movies": best,
    "genre_ranking_statistics": statistics
}

for name, df in results.items():

    destination = output_path + name

    df.coalesce(1).write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(destination)

    print(f"Resultat sauvegarde : {destination}")

ranking.unpersist()
genre_movies.unpersist()
movie_stats.unpersist()

print("\n===== CLASSEMENT PAR GENRE TERMINE =====")

spark.stop()
