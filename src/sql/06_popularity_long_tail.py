from pyspark.sql import SparkSession
import sys

spark = SparkSession.builder \
    .appName("CineReco-PopularityLongTail") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-latest-small"

input_path = f"/opt/cinereco/data/processed/{dataset}/"
output_path = f"/opt/cinereco/results/sql/{dataset}/"

# 1. CHARGEMENT DES DONNEES

ratings = spark.read.parquet(input_path + "ratings")
movies = spark.read.parquet(input_path + "movies")

ratings.createOrReplaceTempView("ratings")
movies.createOrReplaceTempView("movies")

# 2. POPULARITE DE CHAQUE FILM

popularity = spark.sql("""
    WITH rating_stats AS (
        SELECT
            movieId,
            COUNT(*) AS nombre_notes,
            ROUND(AVG(rating), 4) AS note_moyenne
        FROM ratings
        GROUP BY movieId
    )
    SELECT
        m.movieId,
        m.title,
        COALESCE(r.nombre_notes, 0) AS nombre_notes,
        r.note_moyenne
    FROM movies m
    LEFT JOIN rating_stats r
        ON m.movieId = r.movieId
""").cache()

popularity.createOrReplaceTempView("popularity")

# 3. CLASSEMENT DES FILMS

ranked = spark.sql("""
    SELECT
        *,
        ROW_NUMBER() OVER (
            ORDER BY nombre_notes DESC, movieId ASC
        ) AS rang,
        COUNT(*) OVER () AS total_films,
        SUM(nombre_notes) OVER () AS total_notes,
        SUM(nombre_notes) OVER (
            ORDER BY nombre_notes DESC, movieId ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS notes_cumulees
    FROM popularity
""").cache()

ranked.createOrReplaceTempView("ranked_movies")

# 4. TOP 20 DES FILMS POPULAIRES

print("\n===== TOP 20 FILMS POPULAIRES =====")

top20 = spark.sql("""
    SELECT rang, movieId, title,
           nombre_notes, note_moyenne
    FROM ranked_movies
    ORDER BY rang
    LIMIT 20
""")

top20.show(20, truncate=False)

# 5. STATISTIQUES DE POPULARITE

print("\n===== STATISTIQUES DE POPULARITE =====")

statistics = spark.sql("""
    SELECT
        COUNT(*) AS total_films,
        SUM(nombre_notes) AS total_notes,
        SUM(CASE WHEN nombre_notes = 0
            THEN 1 ELSE 0 END) AS films_sans_notes,
        SUM(CASE WHEN nombre_notes BETWEEN 1 AND 5
            THEN 1 ELSE 0 END) AS films_peu_notes,
        ROUND(AVG(nombre_notes), 2) AS moyenne_votes,
        percentile_approx(nombre_notes, 0.5) AS mediane_votes,
        MAX(nombre_notes) AS maximum_votes
    FROM popularity
""")

statistics.show(truncate=False)

# 6. GROUPES DE POPULARITE

print("\n===== GROUPES DE POPULARITE =====")

groups = spark.sql("""
    WITH categories AS (
        SELECT
            nombre_notes,
            CASE
                WHEN nombre_notes = 0 THEN 1
                WHEN nombre_notes <= 5 THEN 2
                WHEN nombre_notes <= 10 THEN 3
                WHEN nombre_notes <= 50 THEN 4
                WHEN nombre_notes <= 100 THEN 5
                ELSE 6
            END AS categorie_id
        FROM popularity
    ),
    grouped AS (
        SELECT
            categorie_id,
            COUNT(*) AS nombre_films,
            SUM(nombre_notes) AS total_notes
        FROM categories
        GROUP BY categorie_id
    )
    SELECT
        categorie_id,
        CASE categorie_id
            WHEN 1 THEN '0 note'
            WHEN 2 THEN '1-5 notes'
            WHEN 3 THEN '6-10 notes'
            WHEN 4 THEN '11-50 notes'
            WHEN 5 THEN '51-100 notes'
            ELSE 'Plus de 100 notes'
        END AS categorie,
        nombre_films,
        total_notes,
        ROUND(
            100.0 * nombre_films /
            SUM(nombre_films) OVER (), 2
        ) AS pourcentage_films,
        ROUND(
            100.0 * total_notes /
            SUM(total_notes) OVER (), 2
        ) AS pourcentage_notes
    FROM grouped
    ORDER BY categorie_id
""")

groups.show(truncate=False)

# 7. CONCENTRATION DES NOTES

print("\n===== CONCENTRATION DE POPULARITE =====")

concentration = spark.sql("""
    SELECT
        ROUND(100.0 * SUM(
            CASE WHEN rang <= CEIL(total_films * 0.01)
            THEN nombre_notes ELSE 0 END
        ) / SUM(nombre_notes), 2) AS part_top_1_pct,

        ROUND(100.0 * SUM(
            CASE WHEN rang <= CEIL(total_films * 0.10)
            THEN nombre_notes ELSE 0 END
        ) / SUM(nombre_notes), 2) AS part_top_10_pct,

        ROUND(100.0 * SUM(
            CASE WHEN rang <= CEIL(total_films * 0.20)
            THEN nombre_notes ELSE 0 END
        ) / SUM(nombre_notes), 2) AS part_top_20_pct
    FROM ranked_movies
""")

concentration.show(truncate=False)

# 8. DONNEES POUR LA COURBE LONG TAIL

long_tail = spark.sql("""
    SELECT
        rang,
        movieId,
        title,
        nombre_notes,
        ROUND(
            100.0 * rang / total_films, 4
        ) AS pourcentage_films_cumules,
        ROUND(
            100.0 * notes_cumulees / total_notes, 4
        ) AS pourcentage_notes_cumulees
    FROM ranked_movies
    ORDER BY rang
""")

# 9. SAUVEGARDE DES RESULTATS

print("\n===== SAUVEGARDE DES RESULTATS =====")

results = {
    "popularity_top20": top20,
    "popularity_statistics": statistics,
    "popularity_groups": groups,
    "popularity_concentration": concentration,
    "popularity_long_tail": long_tail
}

for name, df in results.items():
    destination = output_path + name

    df.coalesce(1).write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(destination)

    print(f"Resultat sauvegarde : {destination}")

ranked.unpersist()
popularity.unpersist()

print("\n===== ANALYSE LONG TAIL TERMINEE =====")

spark.stop()
