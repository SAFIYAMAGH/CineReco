from pyspark.sql import SparkSession
import sys

spark = SparkSession.builder \
    .appName("CineReco-TemporalAnalysis") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-latest-small"

input_path = f"/opt/cinereco/data/processed/{dataset}/"
output_path = f"/opt/cinereco/results/sql/{dataset}/"

# 1. CHARGEMENT DES DONNEES

ratings = spark.read.parquet(input_path + "ratings")
ratings.createOrReplaceTempView("ratings")

# 2. CONVERSION DES DATES

events = spark.sql("""
    SELECT
        userId,
        movieId,
        rating,
        timestamp,
        TO_DATE(FROM_UNIXTIME(timestamp)) AS date_note,
        YEAR(FROM_UNIXTIME(timestamp)) AS annee,
        MONTH(FROM_UNIXTIME(timestamp)) AS mois,
        DAYOFMONTH(FROM_UNIXTIME(timestamp)) AS jour
    FROM ratings
""")

events.createOrReplaceTempView("rating_events")

print("\n===== CONVERSION DES DATES =====")
events.show(10, truncate=False)

# 3. PERIODE DES DONNEES

print("\n===== PERIODE DES DONNEES =====")

period = spark.sql("""
    SELECT
        MIN(date_note) AS premiere_date,
        MAX(date_note) AS derniere_date,
        COUNT(DISTINCT annee) AS nombre_annees,
        COUNT(DISTINCT date_note) AS jours_actifs
    FROM rating_events
""")

period.show(truncate=False)

# 4. ACTIVITE ANNUELLE

print("\n===== EVOLUTION ANNUELLE =====")

annual = spark.sql("""
    WITH yearly AS (
        SELECT
            annee,
            COUNT(*) AS nombre_notes,
            COUNT(DISTINCT userId)
                AS utilisateurs_actifs,
            COUNT(DISTINCT movieId)
                AS films_notes,
            ROUND(AVG(rating), 4)
                AS note_moyenne
        FROM rating_events
        GROUP BY annee
    ),

    first_activity AS (
        SELECT
            userId,
            MIN(annee) AS premiere_annee
        FROM rating_events
        GROUP BY userId
    ),

    new_users AS (
        SELECT
            premiere_annee AS annee,
            COUNT(*) AS nouveaux_utilisateurs
        FROM first_activity
        GROUP BY premiere_annee
    )

    SELECT
        y.*,
        COALESCE(n.nouveaux_utilisateurs, 0)
            AS nouveaux_utilisateurs,

        CASE
            WHEN y.annee = MIN(y.annee) OVER ()
              OR y.annee = MAX(y.annee) OVER ()
            THEN 'Borne du dataset'
            ELSE 'Annee intermediaire'
        END AS couverture

    FROM yearly y
    LEFT JOIN new_users n
        ON y.annee = n.annee
    ORDER BY y.annee
""").cache()

annual.show(100, truncate=False)
annual.createOrReplaceTempView("annual_activity")

# 5. VARIATION ANNUELLE

print("\n===== VARIATION ANNUELLE =====")

growth = spark.sql("""
    WITH previous_year AS (
        SELECT
            annee,
            nombre_notes,
            couverture,

            LAG(annee) OVER (
                ORDER BY annee
            ) AS annee_precedente,

            LAG(nombre_notes) OVER (
                ORDER BY annee
            ) AS notes_annee_precedente,

            LAG(couverture) OVER (
                ORDER BY annee
            ) AS couverture_precedente

        FROM annual_activity
    )

    SELECT
        annee,
        nombre_notes,
        notes_annee_precedente,

        nombre_notes - notes_annee_precedente
            AS difference_notes,

        CASE
            WHEN annee_precedente = annee - 1
             AND couverture = 'Annee intermediaire'
             AND couverture_precedente =
                 'Annee intermediaire'
             AND notes_annee_precedente > 0

            THEN ROUND(
                100.0 *
                (nombre_notes - notes_annee_precedente)
                / notes_annee_precedente,
                2
            )
        END AS variation_pct

    FROM previous_year
    ORDER BY annee
""")

growth.show(100, truncate=False)

# 6. ACTIVITE MENSUELLE

print("\n===== EVOLUTION MENSUELLE =====")

monthly = spark.sql("""
    SELECT
        DATE_FORMAT(date_note, 'yyyy-MM')
            AS periode,
        annee,
        mois,
        COUNT(*) AS nombre_notes,
        COUNT(DISTINCT userId)
            AS utilisateurs_actifs,
        COUNT(DISTINCT movieId)
            AS films_notes,
        ROUND(AVG(rating), 4)
            AS note_moyenne

    FROM rating_events
    GROUP BY
        DATE_FORMAT(date_note, 'yyyy-MM'),
        annee,
        mois
    ORDER BY annee, mois
""").cache()

monthly.show(24, truncate=False)
monthly.createOrReplaceTempView("monthly_activity")

# 7. ANNEES LES PLUS ACTIVES

print("\n===== TOP 5 ANNEES ACTIVES =====")

top_years = spark.sql("""
    SELECT
        annee,
        nombre_notes,
        utilisateurs_actifs,
        note_moyenne
    FROM annual_activity
    ORDER BY nombre_notes DESC, annee ASC
    LIMIT 5
""")

top_years.show(truncate=False)

# 8. MOIS LES PLUS ACTIFS

print("\n===== TOP 10 MOIS ACTIFS =====")

top_months = spark.sql("""
    SELECT
        periode,
        nombre_notes,
        utilisateurs_actifs,
        note_moyenne
    FROM monthly_activity
    ORDER BY nombre_notes DESC, periode ASC
    LIMIT 10
""")

top_months.show(10, truncate=False)

# 9. VALIDATION DES RESULTATS

print("\n===== VALIDATION TEMPORELLE =====")

total = ratings.count()

annual_total = spark.sql("""
    SELECT SUM(nombre_notes) AS total
    FROM annual_activity
""").first()["total"]

monthly_total = spark.sql("""
    SELECT SUM(nombre_notes) AS total
    FROM monthly_activity
""").first()["total"]

print("Total notes original :", total)
print("Total annuel :", annual_total)
print("Total mensuel :", monthly_total)

assert total == annual_total == monthly_total

print("Coherence temporelle : OK")

# 10. SAUVEGARDE DES RESULTATS

print("\n===== SAUVEGARDE DES RESULTATS =====")

results = {
    "temporal_period": period,
    "temporal_annual": annual,
    "temporal_growth": growth,
    "temporal_monthly": monthly,
    "temporal_top_years": top_years,
    "temporal_top_months": top_months
}

for name, df in results.items():
    destination = output_path + name

    df.coalesce(1).write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(destination)

    print(f"Resultat sauvegarde : {destination}")

annual.unpersist()
monthly.unpersist()

print("\n===== ANALYSE TEMPORELLE TERMINEE =====")

spark.stop()
