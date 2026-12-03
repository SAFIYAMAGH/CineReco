
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    DoubleType,
    StringType,
    LongType
)

# ==========================================
# 1. INITIALISATION DE SPARK
# ==========================================

spark = SparkSession.builder \
    .appName("CineReco-DataLoading") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

path = "/opt/cinereco/data/raw/ml-latest-small/"

# ==========================================
# 2. DEFINITION DES SCHEMAS
# ==========================================

ratings_schema = StructType([
    StructField("userId", IntegerType(), True),
    StructField("movieId", IntegerType(), True),
    StructField("rating", DoubleType(), True),
    StructField("timestamp", LongType(), True)
])

movies_schema = StructType([
    StructField("movieId", IntegerType(), True),
    StructField("title", StringType(), True),
    StructField("genres", StringType(), True)
])

tags_schema = StructType([
    StructField("userId", IntegerType(), True),
    StructField("movieId", IntegerType(), True),
    StructField("tag", StringType(), True),
    StructField("timestamp", LongType(), True)
])

links_schema = StructType([
    StructField("movieId", IntegerType(), True),
    StructField("imdbId", StringType(), True),
    StructField("tmdbId", IntegerType(), True)
])

# ==========================================
# 3. CHARGEMENT DES DONNEES
# ==========================================

def load_csv(filename, schema):
    return spark.read \
        .option("header", True) \
        .option("enforceSchema", False) \
        .schema(schema) \
        .csv(path + filename)


ratings = load_csv("ratings.csv", ratings_schema)
movies = load_csv("movies.csv", movies_schema)
tags = load_csv("tags.csv", tags_schema)
links = load_csv("links.csv", links_schema)

# ==========================================
# 4. VERIFICATION DES TABLES
# ==========================================

datasets = {
    "RATINGS": ratings,
    "MOVIES": movies,
    "TAGS": tags,
    "LINKS": links
}

for name, df in datasets.items():

    print(f"\n===== TABLE {name} =====")

    print("Nombre de lignes :", df.count())

    print("\nSchema :")
    df.printSchema()

    print("\nApercu :")
    df.show(5, truncate=False)

# ==========================================
# 5. CREATION DES VUES SQL
# ==========================================

ratings.createOrReplaceTempView("ratings")
movies.createOrReplaceTempView("movies")
tags.createOrReplaceTempView("tags")
links.createOrReplaceTempView("links")

print("\n===== VUES SQL DISPONIBLES =====")

spark.sql("SHOW TABLES").show()

print("\n===== CHARGEMENT TERMINE =====")

spark.stop()
