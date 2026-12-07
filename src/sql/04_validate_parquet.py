from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys

spark = SparkSession.builder \
    .appName("CineReco-ParquetValidation") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-latest-small"

path = f"/opt/cinereco/data/processed/{dataset}/"

expected = {
    "ratings": 100836,
    "movies": 9742,
    "tags": 3683,
    "links": 9742
}

schemas = {
    "ratings": "struct<userId:int,movieId:int,rating:double,timestamp:bigint>",
    "movies": "struct<movieId:int,title:string,genres:string>",
    "tags": "struct<userId:int,movieId:int,tag:string,timestamp:bigint>",
    "links": "struct<movieId:int,imdbId:string,tmdbId:int>"
}

print("\n===== VALIDATION DES FICHIERS PARQUET =====")

tables = {}

for name in schemas:

    df = spark.read.parquet(path + name)
    tables[name] = df

    total = df.count()

    print(f"\nTable : {name}")
    print(f"Nombre de lignes : {total}")

    df.printSchema()

    if df.schema.simpleString() != schemas[name]:
        raise ValueError(f"Schema incorrect : {name}")

    print("Schema : OK")

    if dataset == "ml-latest-small":
        if total != expected[name]:
            raise ValueError(f"Nombre de lignes incorrect : {name}")

        print("Nombre de lignes : OK")

    df.show(3, truncate=False)

    df.createOrReplaceTempView(name)

print("\n===== VERIFICATION DES UTILISATEURS =====")

users = tables["ratings"].select("userId").distinct().count()
print("Nombre d'utilisateurs :", users)

if dataset == "ml-latest-small":
    assert users == 610

print("\n===== VERIFICATION DES ANOMALIES CONSERVEES =====")

missing_tmdb = tables["links"].filter(
    F.col("tmdbId").isNull()
).count()

unknown_genres = tables["movies"].filter(
    F.col("genres") == "(no genres listed)"
).count()

print("Identifiants TMDB manquants :", missing_tmdb)
print("Films sans genre :", unknown_genres)

if dataset == "ml-latest-small":
    assert missing_tmdb == 8
    assert unknown_genres == 34

print("\n===== TEST DE JOINTURE SQL =====")

spark.sql("""
    SELECT
        r.userId,
        m.title,
        r.rating
    FROM ratings r
    JOIN movies m
        ON r.movieId = m.movieId
    LIMIT 10
""").show(truncate=False)

print("\n===== VALIDATION PARQUET REUSSIE =====")

spark.stop()
