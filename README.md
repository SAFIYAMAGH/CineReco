
# CineReco — Moteur de recommandation de films

## 1. Objectif

Développer un moteur de recommandation personnalisé
de films avec Apache Spark et MovieLens 25M.

Le projet comprend :
- SparkSQL : exploration et préparation des données.
- SparkML : filtrage collaboratif ALS et Cold Start.
- GraphX : analyse des communautés de goûts.
- Spark Streaming : tendances et recommandations actualisées.

## 2. Prérequis

- Docker Desktop avec WSL2
- Git
- Visual Studio Code
- Apache Spark 3.5.7
- Python 3.8.10 dans Docker (à vérifier sur chaque poste)

## 3. Répartition du travail

| Responsable | Module | Branche |
|---|---|---|
| Personne 1 | SparkSQL | feature/sparksql |
| Personne 2 | SparkML et Cold Start | feature/sparkml |
| Personne 3 | GraphX et Streaming | feature/graphx-streaming |

## 4. Installation

Cloner le dépôt :

    git clone https://github.com/SAFIYAMAGH/CineReco.git
    cd CineReco

Créer les dossiers nécessaires dans PowerShell :

    New-Item -ItemType Directory -Force -Path data/raw,data/processed,results,docs,config

Démarrer Docker Desktop, puis le cluster :

    docker compose up -d
    docker compose ps

Interfaces Spark :
- Master : http://localhost:8080
- Worker 1 : http://localhost:8091
- Worker 2 : http://localhost:8082

Le cluster comprend un Master et deux Workers.

## 5. Dataset

Développement : MovieLens latest-small.
Traitements définitifs : MovieLens 25M.

Source officielle :
https://grouplens.org/datasets/movielens/

Source alternative pour latest-small :
https://www.kaggle.com/datasets/grouplens/movielens-latest-small

Décompresser latest-small dans :

    data/raw/ml-latest-small/

Fichiers attendus :
- ratings.csv
- movies.csv
- tags.csv
- links.csv
- README.txt

Résultats de référence validés :
- 100 836 notes
- 9 742 films
- 610 utilisateurs
- 3 683 applications de tags

Les datasets ne sont pas stockés dans GitHub.

## 6. Tester Spark

Depuis PowerShell :

    docker exec cinereco-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.sql.shuffle.partitions=4 --executor-memory 1g --executor-cores 1 --total-executor-cores 4 /opt/cinereco/src/sql/test_spark.py

Le test doit afficher les statistiques de MovieLens
et se terminer avec le message TEST TERMINE.

## 7. Conventions communes proposées

- Conserver les identifiants userId et movieId.
- Utiliser des identifiants entiers.
- Utiliser des notes de type Double.
- Conserver le timestamp Unix de type Long.
- Utiliser UTC pour les traitements temporels.
- Utiliser Parquet pour les données préparées.
- Utiliser un découpage chronologique global.
- Proposition : 70 % train, 15 % validation, 15 % test.
- Ne jamais répartir un même timestamp entre deux jeux.
- Éviter toute fuite de données futures.
- Partager les seuils temporels exacts entre les modules.
- Conserver les utilisateurs et films inconnus pour
  mesurer le démarrage à froid.

Les seuils temporels et les métriques de classement
seront validés collectivement avant l'évaluation finale.

## 8. Collaboration GitHub

Chaque membre travaille sur sa propre branche.
La branche main contient les éléments communs
et les fonctionnalités validées.

Les modifications sont intégrées par Pull Request.

## 9. Livrables

- Rapport d'exploration SparkSQL et visualisations.
- Modèle ALS sauvegardé.
- Comparaison des hyperparamètres et des métriques.
- Fonction recommande(utilisateur, N).
- Application de streaming.
- Étude des communautés GraphX.
- Rapport final de 15 à 20 pages.
- Présentation et démonstration.
- README de reproduction.

## 10. État d'avancement

- [x] Configuration Docker Compose
- [x] Cluster Spark Standalone
- [x] Téléchargement MovieLens latest-small
- [x] Validation PySpark et SparkSQL
- [x] Création du dépôt GitHub
- [x] Création des branches individuelles
- [ ] Contrôle qualité des données
- [ ] Exploration SparkSQL
- [ ] Analyse SQL avancée
- [ ] Découpage chronologique
- [ ] SparkML et Cold Start
- [ ] GraphX
- [ ] Spark Streaming
- [ ] Traitement MovieLens 25M
- [ ] Rapport et présentation
