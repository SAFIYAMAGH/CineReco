from pyspark.sql import SparkSession
import sys

spark = SparkSession.builder \
    .appName("CineReco-MovieYearExtraction") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-latest-small"

input_path = f"/opt/cinereco/data/processed/{dataset}/"
output_path = f"/opt/cinereco/results/sql/{dataset}/"

# 1. CHARGEMENT DES FILMS

movies = spark.read.parquet(input_path + "movies")

movies.createOrReplaceTempView("movies")

print("\n===== FILMS AVANT TRANSFORMATION =====")

movies.show(10, truncate=False)

# 2. EXTRACTION DE L'ANNEE

movies_enriched = spark.sql("""
    WITH extracted AS (
        SELECT
            movieId,
            title,
            genres,

            REGEXP_EXTRACT(
                TRIM(title),
                '[(]([0-9]{4})[)]$',
                1
            ) AS year_text

        FROM movies
    ),

    transformed AS (
        SELECT
            movieId,
            title,
            genres,

            CASE
                WHEN year_text <> ''
                THEN TRIM(
                    REGEXP_REPLACE(
                        TRIM(title),
                        '[(][0-9]{4}[)]$',
                        ''
                    )
                )
                ELSE title
            END AS title_clean,

            CASE
                WHEN year_text <> ''
                THEN CAST(year_text AS INT)
                ELSE NULL
            END AS release_year

        FROM extracted
    )

    SELECT
        movieId,
        title,
        title_clean,
        genres,
        release_year,

        CAST(
            FLOOR(release_year / 10) * 10
            AS INT
        ) AS decade

    FROM transformed
""").cache()

movies_enriched.createOrReplaceTempView("movies_enriched")

print("\n===== FILMS APRES TRANSFORMATION =====")

movies_enriched.orderBy("movieId").show(
    20, truncate=False
)

# 3. STATISTIQUES GENERALES

print("\n===== STATISTIQUES DES ANNEES =====")

statistics = spark.sql("""
    SELECT
        COUNT(*) AS total_films,

        COUNT(release_year)
            AS films_avec_annee,

        COUNT(*) - COUNT(release_year)
            AS films_sans_annee,

        MIN(release_year)
            AS annee_minimale,

        MAX(release_year)
            AS annee_maximale,

        ROUND(
            100.0 * COUNT(release_year) / COUNT(*),
            2
        ) AS taux_extraction

    FROM movies_enriched
""")

statistics.show(truncate=False)

# 4. FILMS SANS ANNEE

print("\n===== FILMS SANS ANNEE EXTRAITE =====")

missing_years = spark.sql("""
    SELECT
        movieId,
        title,
        genres
    FROM movies_enriched
    WHERE release_year IS NULL
    ORDER BY movieId
""")

missing_years.show(50, truncate=False)

# 5. DISTRIBUTION DES FILMS PAR ANNEE

print("\n===== DISTRIBUTION PAR ANNEE =====")

year_distribution = spark.sql("""
    SELECT
        release_year,
        COUNT(*) AS nombre_films
    FROM movies_enriched
    WHERE release_year IS NOT NULL
    GROUP BY release_year
    ORDER BY release_year
""")

year_distribution.show(150, truncate=False)

# 6. DISTRIBUTION DES FILMS PAR DECENNIE

print("\n===== DISTRIBUTION PAR DECENNIE =====")

decade_distribution = spark.sql("""
    SELECT
        decade,
        COUNT(*) AS nombre_films,

        ROUND(
            100.0 * COUNT(*) /
            SUM(COUNT(*)) OVER (),
            2
        ) AS pourcentage

    FROM movies_enriched
    WHERE decade IS NOT NULL
    GROUP BY decade
    ORDER BY decade
""")

decade_distribution.show(50, truncate=False)

# 7. VALIDATION

print("\n===== VALIDATION DE LA TRANSFORMATION =====")

before = movies.count()
after = movies_enriched.count()

distinct_ids = movies_enriched.select(
    "movieId"
).distinct().count()

print("Films avant transformation :", before)
print("Films apres transformation :", after)
print("Identifiants uniques :", distinct_ids)

assert before == after == distinct_ids

print("Aucune perte de films : OK")

# 8. SAUVEGARDE DE LA TABLE ENRICHIE

destination = input_path + "movies_enriched"

movies_enriched.write \
    .mode("overwrite") \
    .parquet(destination)

print("\nTable enrichie sauvegardee :", destination)

# 9. SAUVEGARDE DES RESULTATS CSV

print("\n===== SAUVEGARDE DES RESULTATS =====")

results = {
    "movie_year_statistics": statistics,
    "movie_year_distribution": year_distribution,
    "movie_decade_distribution": decade_distribution,
    "movie_missing_years": missing_years
}

for name, df in results.items():

    destination = output_path + name

    df.coalesce(1).write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(destination)

    print(f"Resultat sauvegarde : {destination}")

movies_enriched.unpersist()

print("\n===== EXTRACTION DES ANNEES TERMINEE =====")

spark.stop()
