
from pyspark.sql import SparkSession

# 1. Création de la session Spark
spark = SparkSession.builder \
    .appName("CineReco-SQL-Test") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Chemin du dataset
path = "/opt/cinereco/data/raw/ml-latest-small/"

# 3. Chargement des fichiers CSV
ratings = spark.read.csv(
    path + "ratings.csv", header=True, inferSchema=True
)

movies = spark.read.csv(
    path + "movies.csv", header=True, inferSchema=True
)

tags = spark.read.csv(
    path + "tags.csv", header=True, inferSchema=True
)

links = spark.read.csv(
    path + "links.csv", header=True, inferSchema=True
)

# 4. Vérification des données
print("\n===== ENVIRONNEMENT SPARK =====")
print("Version Spark :", spark.version)
print("Master :", spark.sparkContext.master)

print("\n===== DATASET MOVIELENS =====")
print("Nombre de notes :", ratings.count())
print("Nombre de films :", movies.count())
print("Nombre de tags :", tags.count())
print("Nombre de liens :", links.count())
print("Nombre d'utilisateurs :", ratings.select("userId").distinct().count())

# 5. Affichage des premières notes
print("\n===== APERCU DES NOTES =====")
ratings.show(5)

# 6. Première requête SparkSQL
ratings.createOrReplaceTempView("ratings")

print("\n===== PREMIERE REQUETE SQL =====")

spark.sql("""
    SELECT rating, COUNT(*) AS nombre_notes
    FROM ratings
    GROUP BY rating
    ORDER BY rating
""").show()

# 7. Fermer la session
spark.stop()

print("\n===== TEST TERMINE =====")
