from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys

spark = SparkSession.builder \
    .appName("CineReco-TemporalSplit") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-latest-small"

input_path = f"/opt/cinereco/data/processed/{dataset}/"
output_path = f"/opt/cinereco/results/sql/{dataset}/"
split_path = input_path + "ratings_split/"

# ==========================================
# 1. CHARGEMENT DES NOTES
# ==========================================

ratings = spark.read.parquet(
    input_path + "ratings"
).cache()

total = ratings.count()

print("\n===== DONNEES ORIGINALES =====")
print("Nombre total de notes :", total)

# ==========================================
# 2. CALCUL DES SEUILS TEMPORELS
# ==========================================

thresholds = ratings.approxQuantile(
    "timestamp",
    [0.70, 0.85],
    0.0001
)

train_cutoff = int(thresholds[0])
validation_cutoff = int(thresholds[1])

assert train_cutoff < validation_cutoff

print("\n===== SEUILS TEMPORELS =====")

print("Fin Train :", train_cutoff)
print("Fin Validation :", validation_cutoff)

# ==========================================
# 3. DECOUPAGE CHRONOLOGIQUE
# ==========================================

ratings.createOrReplaceTempView("ratings")

train = spark.sql(f"""
    SELECT *
    FROM ratings
    WHERE timestamp <= {train_cutoff}
""").cache()

validation = spark.sql(f"""
    SELECT *
    FROM ratings
    WHERE timestamp > {train_cutoff}
      AND timestamp <= {validation_cutoff}
""").cache()

test = spark.sql(f"""
    SELECT *
    FROM ratings
    WHERE timestamp > {validation_cutoff}
""").cache()

datasets = {
    "train": train,
    "validation": validation,
    "test": test
}

# ==========================================
# 4. STATISTIQUES DES ENSEMBLES
# ==========================================

def summarize(df, name):

    df.createOrReplaceTempView("current_split")

    return spark.sql(f"""
        SELECT
            '{name}' AS ensemble,
            COUNT(*) AS nombre_notes,

            ROUND(
                100.0 * COUNT(*) / {total},
                4
            ) AS pourcentage,

            COUNT(DISTINCT userId)
                AS utilisateurs,

            COUNT(DISTINCT movieId)
                AS films,

            ROUND(AVG(rating), 4)
                AS note_moyenne,

            MIN(timestamp)
                AS timestamp_min,

            MAX(timestamp)
                AS timestamp_max,

            FROM_UNIXTIME(MIN(timestamp))
                AS date_debut,

            FROM_UNIXTIME(MAX(timestamp))
                AS date_fin

        FROM current_split
    """)

summary = summarize(train, "train") \
    .unionByName(summarize(validation, "validation")) \
    .unionByName(summarize(test, "test")) \
    .cache()

print("\n===== STATISTIQUES TRAIN VALIDATION TEST =====")

summary.show(truncate=False)

# ==========================================
# 5. VALIDATION DU DECOUPAGE
# ==========================================

stats = {
    row["ensemble"]: row.asDict()
    for row in summary.collect()
}

train_count = stats["train"]["nombre_notes"]
validation_count = stats["validation"]["nombre_notes"]
test_count = stats["test"]["nombre_notes"]

assert train_count > 0
assert validation_count > 0
assert test_count > 0

assert total == (
    train_count + validation_count + test_count
)

assert (
    stats["train"]["timestamp_max"]
    < stats["validation"]["timestamp_min"]
)

assert (
    stats["validation"]["timestamp_max"]
    < stats["test"]["timestamp_min"]
)

print("\n===== VALIDATION DU DECOUPAGE =====")

print("Total original :", total)

print("Total apres decoupage :",
      train_count + validation_count + test_count)

print("Aucune perte de notes : OK")
print("Aucun chevauchement temporel : OK")
print("Ordre chronologique : OK")

# ==========================================
# 6. DETECTION DU COLD START
# ==========================================

train_users = train.select(
    "userId"
).distinct()

train_movies = train.select(
    "movieId"
).distinct()

train_users.createOrReplaceTempView("train_users")
train_movies.createOrReplaceTempView("train_movies")


def cold_start(df, name):

    df.createOrReplaceTempView("evaluation_data")

    return spark.sql(f"""
        WITH classified AS (
            SELECT
                e.userId,
                e.movieId,

                CASE
                    WHEN u.userId IS NULL
                     AND m.movieId IS NULL
                    THEN 'Nouvel utilisateur et nouveau film'

                    WHEN u.userId IS NULL
                    THEN 'Nouvel utilisateur'

                    WHEN m.movieId IS NULL
                    THEN 'Nouveau film'

                    ELSE 'Warm Start'
                END AS profil

            FROM evaluation_data e

            LEFT JOIN train_users u
                ON e.userId = u.userId

            LEFT JOIN train_movies m
                ON e.movieId = m.movieId
        ),

        aggregated AS (
            SELECT
                profil,
                COUNT(*) AS nombre_notes,

                COUNT(DISTINCT userId)
                    AS utilisateurs,

                COUNT(DISTINCT movieId)
                    AS films

            FROM classified
            GROUP BY profil
        )

        SELECT
            '{name}' AS ensemble,
            profil,
            nombre_notes,
            utilisateurs,
            films,

            ROUND(
                100.0 * nombre_notes
                / SUM(nombre_notes) OVER (),
                4
            ) AS pourcentage

        FROM aggregated
    """)


cold = cold_start(validation, "validation") \
    .unionByName(cold_start(test, "test")) \
    .cache()

print("\n===== ANALYSE DU COLD START =====")

cold.orderBy(
    "ensemble", "profil"
).show(20, truncate=False)

cold_totals = {
    row["ensemble"]: row["total"]
    for row in cold.groupBy("ensemble")
        .agg(F.sum("nombre_notes").alias("total"))
        .collect()
}

assert cold_totals["validation"] == validation_count
assert cold_totals["test"] == test_count

print("Validation des profils Cold Start : OK")

# ==========================================
# 7. SAUVEGARDE PARQUET
# ==========================================

print("\n===== SAUVEGARDE TRAIN VALIDATION TEST =====")

for name, df in datasets.items():

    destination = split_path + name

    df.write \
        .mode("overwrite") \
        .parquet(destination)

    print("Table sauvegardee :", destination)

# ==========================================
# 8. SAUVEGARDE DES SEUILS
# ==========================================

metadata = spark.createDataFrame(
    [
        (
            dataset,
            train_cutoff,
            validation_cutoff,
            0.70,
            0.15,
            0.15
        )
    ],
    [
        "dataset",
        "train_cutoff",
        "validation_cutoff",
        "target_train",
        "target_validation",
        "target_test"
    ]
)

# ==========================================
# 9. SAUVEGARDE DES RESULTATS CSV
# ==========================================

results = {
    "split_statistics": summary,
    "split_cold_start": cold,
    "split_cutoffs": metadata
}

for name, df in results.items():

    destination = output_path + name

    df.coalesce(1).write \
        .mode("overwrite") \
        .option("header", True) \
        .csv(destination)

    print("Resultat sauvegarde :", destination)

for df in datasets.values():
    df.unpersist()

summary.unpersist()
cold.unpersist()
ratings.unpersist()

print("\n===== DECOUPAGE CHRONOLOGIQUE TERMINE =====")

spark.stop()
