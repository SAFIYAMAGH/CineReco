from pyspark.sql import SparkSession
import sys

# ==========================================
# 1. INITIALISATION DE SPARK
# ==========================================

spark = SparkSession.builder \
    .appName("CineReco-RatingDistribution") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-latest-small"

input_path = f"/opt/cinereco/data/processed/{dataset}/"
output_path = f"/opt/cinereco/results/sql/{dataset}/"

# ==========================================
# 2. CHARGEMENT DES DONNEES PARQUET
# ==========================================

ratings = spark.read.parquet(input_path + "ratings")

ratings.createOrReplaceTempView("ratings")

# ==========================================
# 3. STATISTIQUES GENERALES
# ==========================================

print("\n===== STATISTIQUES GENERALES =====")

statistics = spark.sql("""
    SELECT
        COUNT(*) AS nombre_notes,
        COUNT(DISTINCT userId) AS nombre_utilisateurs,
        COUNT(DISTINCT movieId) AS films_notes,
        ROUND(AVG(rating), 4) AS note_moyenne,
        MIN(rating) AS note_minimale,
        MAX(rating) AS note_maximale,
        percentile_approx(rating, 0.5) AS mediane,
        ROUND(STDDEV_POP(rating), 4) AS ecart_type
    FROM ratings
""")

statistics.show(truncate=False)

# ==========================================
# 4. DISTRIBUTION DES NOTES
# ==========================================

print("\n===== DISTRIBUTION DES NOTES =====")

distribution = spark.sql("""
    SELECT
        rating,
        COUNT(*) AS nombre_notes,
        ROUND(
            100.0 * COUNT(*) / SUM(COUNT(*)) OVER (),
            2
        ) AS pourcentage
    FROM ratings
    GROUP BY rating
    ORDER BY rating
""")

distribution.show(10, truncate=False)

# ==========================================
# 5. NOTE LA PLUS FREQUENTE
# ==========================================

print("\n===== NOTE LA PLUS FREQUENTE =====")

spark.sql("""
    SELECT
        rating,
        COUNT(*) AS nombre_notes
    FROM ratings
    GROUP BY rating
    ORDER BY nombre_notes DESC, rating ASC
    LIMIT 1
""").show()

# ==========================================
# 6. CATEGORIES DES NOTES
# ==========================================

print("\n===== CATEGORIES DES NOTES =====")

categories = spark.sql("""
    WITH categorized AS (
        SELECT
            CASE
                WHEN rating <= 2 THEN 'Negative'
                WHEN rating < 4 THEN 'Intermediaire'
                ELSE 'Positive'
            END AS categorie
        FROM ratings
    )
    SELECT
        categorie,
        COUNT(*) AS nombre_notes,
        ROUND(
            100.0 * COUNT(*) / SUM(COUNT(*)) OVER (),
            2
        ) AS pourcentage
    FROM categorized
    GROUP BY categorie
    ORDER BY nombre_notes DESC
""")

categories.show(truncate=False)

# ==========================================
# 7. SAUVEGARDE DES RESULTATS
# ==========================================

print("\n===== SAUVEGARDE DES RESULTATS =====")

results = {
    "rating_statistics": statistics,
    "rating_distribution": distribution,
    "rating_categories": categories
}

for name, df in results.items():

    destination = output_path + name

    df.coalesce(1).write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(destination)

    print(f"Resultat sauvegarde : {destination}")

print("\n===== ANALYSE DES NOTES TERMINEE =====")

spark.stop()
