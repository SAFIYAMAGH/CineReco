from pyspark.sql import SparkSession
import sys

spark = SparkSession.builder \
    .appName("CineReco-UserBias") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-latest-small"

input_path = f"/opt/cinereco/data/processed/{dataset}/"
output_path = f"/opt/cinereco/results/sql/{dataset}/"

# 1. CHARGEMENT DES DONNEES

ratings = spark.read.parquet(input_path + "ratings")
ratings.createOrReplaceTempView("ratings")

# 2. MOYENNE GLOBALE

print("\n===== MOYENNE GLOBALE =====")

spark.sql("""
    SELECT
        ROUND(AVG(rating), 4) AS moyenne_globale
    FROM ratings
""").show()

# 3. CALCUL DU BIAIS UTILISATEUR

user_bias = spark.sql("""
    WITH film_stats AS (
        SELECT
            movieId,
            COUNT(*) AS nb_votes,
            SUM(rating) AS somme_notes
        FROM ratings
        GROUP BY movieId
    ),

    rating_comparison AS (
        SELECT
            r.userId,
            r.rating,

            CASE
                WHEN f.nb_votes >= 6
                THEN r.rating -
                    (f.somme_notes - r.rating)
                    / (f.nb_votes - 1)
            END AS ecart_film

        FROM ratings r
        JOIN film_stats f
            ON r.movieId = f.movieId
    ),

    user_stats AS (
        SELECT
            userId,
            COUNT(*) AS nombre_notes,
            AVG(rating) AS moyenne_utilisateur,
            STDDEV_POP(rating) AS ecart_type,
            COUNT(ecart_film) AS notes_comparables,
            AVG(ecart_film) AS biais_ajuste
        FROM rating_comparison
        GROUP BY userId
    ),

    global_stats AS (
        SELECT AVG(rating) AS moyenne_globale
        FROM ratings
    )

    SELECT
        u.userId,
        u.nombre_notes,
        ROUND(u.moyenne_utilisateur, 4)
            AS moyenne_utilisateur,

        ROUND(g.moyenne_globale, 4)
            AS moyenne_globale,

        ROUND(u.ecart_type, 4)
            AS ecart_type,

        ROUND(
            u.moyenne_utilisateur - g.moyenne_globale,
            4
        ) AS biais_simple,

        u.notes_comparables,

        ROUND(u.biais_ajuste, 4)
            AS biais_ajuste,

        CASE
            WHEN u.nombre_notes < 20
                THEN 'Historique insuffisant'
            WHEN u.moyenne_utilisateur -
                 g.moyenne_globale >= 0.5
                THEN 'Indulgent'
            WHEN u.moyenne_utilisateur -
                 g.moyenne_globale <= -0.5
                THEN 'Severe'
            ELSE 'Neutre'
        END AS profil_simple,

        CASE
            WHEN u.notes_comparables < 20
                THEN 'Historique insuffisant'
            WHEN u.biais_ajuste >= 0.5
                THEN 'Indulgent'
            WHEN u.biais_ajuste <= -0.5
                THEN 'Severe'
            ELSE 'Neutre'
        END AS profil_ajuste

    FROM user_stats u
    CROSS JOIN global_stats g
""").cache()

user_bias.createOrReplaceTempView("user_bias")

# 4. STATISTIQUES GENERALES

print("\n===== STATISTIQUES DES UTILISATEURS =====")

statistics = spark.sql("""
    SELECT
        COUNT(*) AS nombre_utilisateurs,
        MIN(nombre_notes) AS minimum_notes,
        MAX(nombre_notes) AS maximum_notes,
        ROUND(AVG(nombre_notes), 2) AS moyenne_notes,
        ROUND(MIN(moyenne_utilisateur), 4)
            AS moyenne_minimale,
        ROUND(MAX(moyenne_utilisateur), 4)
            AS moyenne_maximale
    FROM user_bias
""")

statistics.show(truncate=False)

# 5. TOP 10 UTILISATEURS INDULGENTS

print("\n===== TOP 10 UTILISATEURS INDULGENTS =====")

top_indulgent = spark.sql("""
    SELECT
        userId,
        nombre_notes,
        moyenne_utilisateur,
        biais_simple,
        notes_comparables,
        biais_ajuste
    FROM user_bias
    WHERE profil_ajuste = 'Indulgent'
    ORDER BY biais_ajuste DESC, userId ASC
    LIMIT 10
""")

top_indulgent.show(10, truncate=False)

# 6. TOP 10 UTILISATEURS SEVERES

print("\n===== TOP 10 UTILISATEURS SEVERES =====")

top_severe = spark.sql("""
    SELECT
        userId,
        nombre_notes,
        moyenne_utilisateur,
        biais_simple,
        notes_comparables,
        biais_ajuste
    FROM user_bias
    WHERE profil_ajuste = 'Severe'
    ORDER BY biais_ajuste ASC, userId ASC
    LIMIT 10
""")

top_severe.show(10, truncate=False)

# 7. DISTRIBUTION DES PROFILS SIMPLES

print("\n===== DISTRIBUTION DES PROFILS SIMPLES =====")

simple_profiles = spark.sql("""
    SELECT
        profil_simple AS profil,
        COUNT(*) AS nombre_utilisateurs,
        ROUND(
            100.0 * COUNT(*) / SUM(COUNT(*)) OVER (),
            2
        ) AS pourcentage
    FROM user_bias
    GROUP BY profil_simple
    ORDER BY nombre_utilisateurs DESC
""")

simple_profiles.show(truncate=False)

# 8. DISTRIBUTION DES PROFILS AJUSTES

print("\n===== DISTRIBUTION DES PROFILS AJUSTES =====")

adjusted_profiles = spark.sql("""
    SELECT
        profil_ajuste AS profil,
        COUNT(*) AS nombre_utilisateurs,
        ROUND(
            100.0 * COUNT(*) / SUM(COUNT(*)) OVER (),
            2
        ) AS pourcentage
    FROM user_bias
    GROUP BY profil_ajuste
    ORDER BY nombre_utilisateurs DESC
""")

adjusted_profiles.show(truncate=False)

# 9. COMPARAISON DES DEUX METHODES

print("\n===== COMPARAISON DES DEUX METHODES =====")

comparison = spark.sql("""
    SELECT
        profil_simple,
        profil_ajuste,
        COUNT(*) AS nombre_utilisateurs
    FROM user_bias
    GROUP BY profil_simple, profil_ajuste
    ORDER BY profil_simple, profil_ajuste
""")

comparison.show(20, truncate=False)

# 10. SAUVEGARDE DES RESULTATS

print("\n===== SAUVEGARDE DES RESULTATS =====")

results = {
    "user_bias_details": user_bias,
    "user_statistics": statistics,
    "user_top_indulgent": top_indulgent,
    "user_top_severe": top_severe,
    "user_profiles_simple": simple_profiles,
    "user_profiles_adjusted": adjusted_profiles,
    "user_bias_comparison": comparison
}

for name, df in results.items():

    destination = output_path + name

    df.coalesce(1).write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(destination)

    print(f"Resultat sauvegarde : {destination}")

user_bias.unpersist()

print("\n===== ANALYSE BIAIS UTILISATEURS TERMINEE =====")

spark.stop()
