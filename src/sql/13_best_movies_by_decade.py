from pyspark.sql import SparkSession
import sys

spark = SparkSession.builder \
    .appName("CineReco-BestMoviesByDecade") \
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
movies = spark.read.parquet(input_path + "movies_enriched")

ratings.createOrReplaceTempView("ratings")
movies.createOrReplaceTempView("movies_enriched")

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
""")

movie_stats.createOrReplaceTempView("movie_stats")

# ==========================================
# 3. JOINTURE DES FILMS ET DES NOTES
# ==========================================

decade_movies = spark.sql(f"""
    SELECT
        m.movieId,
        m.title_clean,
        m.release_year,
        m.decade,

        COALESCE(s.nombre_notes, 0)
            AS nombre_notes,

        s.moyenne_exacte,
        s.ecart_type,

        CASE
            WHEN s.nombre_notes >= {min_votes}
            THEN 1
            ELSE 0
        END AS eligible

    FROM movies_enriched m

    LEFT JOIN movie_stats s
        ON m.movieId = s.movieId

    WHERE m.decade IS NOT NULL
""").cache()

decade_movies.createOrReplaceTempView("decade_movies")

# ==========================================
# 4. COUVERTURE DES DECENNIES
# ==========================================

print("\n===== COUVERTURE DES DECENNIES =====")

coverage = spark.sql("""
    SELECT
        decade,
        COUNT(*) AS nombre_films,

        SUM(eligible)
            AS films_eligibles,

        COUNT(*) - SUM(eligible)
            AS films_non_eligibles,

        ROUND(
            100.0 * SUM(eligible) / COUNT(*),
            2
        ) AS taux_eligibilite

    FROM decade_movies
    GROUP BY decade
    ORDER BY decade
""")

coverage.show(100, truncate=False)

# ==========================================
# 5. CLASSEMENT PAR DECENNIE
# ==========================================

ranking = spark.sql("""
    SELECT
        decade,
        movieId,
        title_clean,
        release_year,
        nombre_notes,

        ROUND(moyenne_exacte, 4)
            AS note_moyenne,

        ROUND(ecart_type, 4)
            AS ecart_type,

        ROW_NUMBER() OVER (
            PARTITION BY decade
            ORDER BY
                moyenne_exacte DESC,
                nombre_notes DESC,
                movieId ASC
        ) AS rang,

        DENSE_RANK() OVER (
            PARTITION BY decade
            ORDER BY moyenne_exacte DESC
        ) AS rang_note

    FROM decade_movies
    WHERE eligible = 1
""").cache()

ranking.createOrReplaceTempView("decade_ranking")

# ==========================================
# 6. TOP 10 PAR DECENNIE
# ==========================================

print("\n===== TOP 10 FILMS PAR DECENNIE =====")

top10 = spark.sql("""
    SELECT *
    FROM decade_ranking
    WHERE rang <= 10
    ORDER BY decade, rang
""")

top10.show(200, truncate=False)

# ==========================================
# 7. MEILLEUR FILM PAR DECENNIE
# ==========================================

print("\n===== MEILLEUR FILM PAR DECENNIE =====")

best = spark.sql("""
    SELECT
        decade,
        movieId,
        title_clean,
        release_year,
        nombre_notes,
        note_moyenne
    FROM decade_ranking
    WHERE rang = 1
    ORDER BY decade
""")

best.show(100, truncate=False)

# ==========================================
# 8. STATISTIQUES PAR DECENNIE
# ==========================================

print("\n===== STATISTIQUES PAR DECENNIE =====")

statistics = spark.sql("""
    SELECT
        decade,

        COUNT(*) AS nombre_films,

        SUM(nombre_notes) AS total_votes,

        SUM(eligible) AS films_eligibles,

        ROUND(
            AVG(moyenne_exacte),
            4
        ) AS moyenne_par_film,

        ROUND(
            SUM(moyenne_exacte * nombre_notes)
            / NULLIF(SUM(nombre_notes), 0),
            4
        ) AS moyenne_ponderee_votes,

        ROUND(
            MAX(CASE
                WHEN eligible = 1
                THEN moyenne_exacte
            END),
            4
        ) AS meilleure_note_eligible

    FROM decade_movies
    GROUP BY decade
    ORDER BY decade
""")

statistics.show(100, truncate=False)

# ==========================================
# 9. DECENNIES SANS FILM ELIGIBLE
# ==========================================

print("\n===== DECENNIES SANS CLASSEMENT =====")

coverage.filter(
    "films_eligibles = 0"
).show(100, truncate=False)

# ==========================================
# 10. VALIDATION
# ==========================================

print("\n===== VALIDATION DES CLASSEMENTS =====")

total_movies = movies.count()

missing_years = movies.filter(
    "decade IS NULL"
).count()

known_decades = decade_movies.count()

total_decades = decade_movies.select(
    "decade"
).distinct().count()

ranked_decades = ranking.select(
    "decade"
).distinct().count()

invalid_votes = ranking.filter(
    f"nombre_notes < {min_votes}"
).count()

duplicates = top10.groupBy(
    "decade", "rang"
).count().filter("count > 1").count()

invalid_sizes = top10.groupBy(
    "decade"
).count().filter("count > 10").count()

print("Total films :", total_movies)
print("Films sans decennie :", missing_years)
print("Films avec decennie :", known_decades)
print("Decennies du catalogue :", total_decades)
print("Decennies classees :", ranked_decades)
print("Films dans les Top 10 :", top10.count())
print("Meilleurs films :", best.count())
print("Films sous le seuil :", invalid_votes)
print("Rangs dupliques :", duplicates)

assert total_movies == known_decades + missing_years
assert best.count() == ranked_decades
assert invalid_votes == 0
assert duplicates == 0
assert invalid_sizes == 0

print("Validation des classements : OK")

# ==========================================
# 11. SAUVEGARDE DES RESULTATS
# ==========================================

print("\n===== SAUVEGARDE DES RESULTATS =====")

results = {
    "decade_ranking_coverage": coverage,
    "decade_movie_ranking": ranking.orderBy("decade", "rang"),
    "decade_top10_movies": top10,
    "decade_best_movies": best,
    "decade_ranking_statistics": statistics
}

for name, df in results.items():

    destination = output_path + name

    df.coalesce(1).write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(destination)

    print(f"Resultat sauvegarde : {destination}")

ranking.unpersist()
decade_movies.unpersist()

print("\n===== CLASSEMENT PAR DECENNIE TERMINE =====")

spark.stop()
