
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys

# ==========================================
# 1. INITIALISATION DE SPARK
# ==========================================

spark = SparkSession.builder \
    .appName("CineReco-DataQuality") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-latest-small"

path = f"/opt/cinereco/data/raw/{dataset}/"

# ==========================================
# 2. CHARGEMENT DES DONNEES
# ==========================================

schemas = {
    "ratings": "userId INT, movieId INT, rating DOUBLE, timestamp LONG",
    "movies": "movieId INT, title STRING, genres STRING",
    "tags": "userId INT, movieId INT, tag STRING, timestamp LONG",
    "links": "movieId INT, imdbId STRING, tmdbId INT"
}

tables = {}

for name, schema in schemas.items():

    df = spark.read \
        .option("header", True) \
        .option("enforceSchema", False) \
        .schema(schema) \
        .option("escape", chr(34)).csv(path + name + ".csv")

    tables[name] = df

    df.createOrReplaceTempView(name)

# ==========================================
# 3. VALEURS MANQUANTES
# ==========================================

print("\n===== VALEURS MANQUANTES =====")

for name, df in tables.items():

    print(f"\nTable : {name}")

    df.select([
        F.count(
            F.when(F.col(c).isNull(), 1)
        ).alias(c)
        for c in df.columns
    ]).show()

# ==========================================
# 4. DOUBLONS EXACTS
# ==========================================

print("\n===== DOUBLONS EXACTS =====")

for name, df in tables.items():

    total = df.count()
    distinct = df.dropDuplicates().count()

    print(f"{name} : {total - distinct} doublons")

# ==========================================
# 5. DOUBLONS SUR LES CLES
# ==========================================

print("\n===== DOUBLONS SUR LES CLES =====")

print("Notes multiples pour un utilisateur et un film :")

spark.sql("""
    SELECT userId, movieId, COUNT(*) AS occurrences
    FROM ratings
    GROUP BY userId, movieId
    HAVING COUNT(*) > 1
""").show()

print("Identifiants de films dupliques :")

spark.sql("""
    SELECT movieId, COUNT(*) AS occurrences
    FROM movies
    GROUP BY movieId
    HAVING COUNT(*) > 1
""").show()

print("Identifiants de liens dupliques :")

spark.sql("""
    SELECT movieId, COUNT(*) AS occurrences
    FROM links
    GROUP BY movieId
    HAVING COUNT(*) > 1
""").show()

# ==========================================
# 6. NOTES INVALIDES
# ==========================================

print("\n===== NOTES INVALIDES =====")

spark.sql("""
    SELECT COUNT(*) AS notes_invalides
    FROM ratings
    WHERE rating IS NULL
       OR isnan(rating)
       OR rating < 0.5
       OR rating > 5.0
       OR rating * 2 <> FLOOR(rating * 2)
""").show()

# ==========================================
# 7. IDENTIFIANTS INVALIDES
# ==========================================

print("\n===== IDENTIFIANTS INVALIDES =====")

spark.sql("""
    SELECT COUNT(*) AS identifiants_invalides
    FROM ratings
    WHERE userId IS NULL
       OR movieId IS NULL
       OR userId <= 0
       OR movieId <= 0
""").show()

# ==========================================
# 8. VALIDATION DES TIMESTAMPS
# ==========================================

print("\n===== TIMESTAMPS INVALIDES =====")

for name in ["ratings", "tags"]:

    print(f"Table : {name}")

    spark.sql(f"""
        SELECT COUNT(*) AS timestamps_invalides
        FROM {name}
        WHERE timestamp IS NULL
           OR timestamp <= 0
           OR timestamp > unix_timestamp()
    """).show()

print("\n===== PERIODE DES NOTES (UTC) =====")

spark.sql("""
    SELECT
        FROM_UNIXTIME(MIN(timestamp)) AS premiere_note,
        FROM_UNIXTIME(MAX(timestamp)) AS derniere_note
    FROM ratings
""").show(truncate=False)

# ==========================================
# 9. INTEGRITE REFERENTIELLE
# ==========================================

print("\n===== INTEGRITE REFERENTIELLE =====")

print("Notes associees a des films inexistants :")

spark.sql("""
    SELECT COUNT(*) AS notes_orphelines
    FROM ratings r
    LEFT ANTI JOIN movies m
    ON r.movieId = m.movieId
""").show()

print("Tags associes a des films inexistants :")

spark.sql("""
    SELECT COUNT(*) AS tags_orphelins
    FROM tags t
    LEFT ANTI JOIN movies m
    ON t.movieId = m.movieId
""").show()

print("Liens associes a des films inexistants :")

spark.sql("""
    SELECT COUNT(*) AS liens_orphelins
    FROM links l
    LEFT ANTI JOIN movies m
    ON l.movieId = m.movieId
""").show()

# ==========================================
# 10. QUALITE DES CHAMPS TEXTUELS
# ==========================================

print("\n===== QUALITE DES CHAMPS TEXTUELS =====")

spark.sql("""
    SELECT COUNT(*) AS titres_vides
    FROM movies
    WHERE title IS NULL OR TRIM(title) = ''
""").show()

spark.sql("""
    SELECT COUNT(*) AS genres_non_renseignes
    FROM movies
    WHERE genres IS NULL
       OR TRIM(genres) = ''
       OR genres = '(no genres listed)'
""").show()

spark.sql("""
    SELECT COUNT(*) AS tags_vides
    FROM tags
    WHERE tag IS NULL OR TRIM(tag) = ''
""").show()

print("\n===== CONTROLE QUALITE TERMINE =====")

spark.stop()

