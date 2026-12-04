# 🎬 CinéReco — Moteur de recommandation de films

![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.7-E25A1C)
![Python](https://img.shields.io/badge/Python-PySpark-3776AB)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED)
![Dataset](https://img.shields.io/badge/MovieLens-25M-16A34A)
![SparkSQL](https://img.shields.io/badge/SparkSQL-Validated-success)

## 1. Présentation du projet

CinéReco est un projet Big Data de recommandation personnalisée
de films utilisant Apache Spark et le dataset MovieLens 25M.

Le projet combine quatre modules complémentaires :

- SparkSQL : exploration, nettoyage et préparation des données.
- SparkML : filtrage collaboratif ALS et gestion du Cold Start.
- GraphX : analyse des graphes et des communautés de goûts.
- Spark Streaming : analyse des tendances et recommandations actualisées.

Le développement est réalisé sur MovieLens latest-small avant
le passage au dataset complet MovieLens 25M.

## 2. Objectifs

- Comprendre les comportements des utilisateurs.
- Étudier la distribution des évaluations.
- Analyser le phénomène Long Tail.
- Identifier les utilisateurs indulgents et sévères.
- Étudier les évolutions temporelles.
- Construire des classements de films par genre et décennie.
- Exploiter les annotations et le Tag Genome.
- Préparer des recommandations personnalisées.
- Analyser les communautés de goûts.
- Actualiser les recommandations à partir de flux temporels.

## 3. Répartition du travail

| Responsable | Module | Branche Git |
|---|---|---|
| Personne 1 | SparkSQL et préparation des données | feature/sparksql |
| Personne 2 | SparkML, ALS et Cold Start | feature/sparkml |
| Personne 3 | GraphX et Spark Streaming | feature/graphx-streaming |

Chaque membre travaille sur son propre environnement local.

Les modifications sont intégrées dans main par Pull Request
après validation collective.

## 4. Architecture fonctionnelle cible

```mermaid
code README.mdflowchart TD
    A[MovieLens CSV] --> B[SparkSQL]
    B --> C[Controle qualite et nettoyage]
    C --> D[Tables Parquet]
    D --> E[Analyses exploratoires]
    D --> F[Decoupage chronologique]
    D --> G[Tag Genome]
    E --> H[CSV et visualisations]
    F --> I[SparkML ALS]
    G --> I
    D --> J[GraphX]
    A --> K[Spark Streaming]
    I --> K
    I --> L[Recommandations]
    J --> L
    K --> L
```

Le module SparkSQL est validé sur les deux datasets.
L'intégration des autres modules reste à confirmer collectivement.

## 5. Architecture technique

Le cluster Spark Standalone est déployé avec Docker Compose.

```mermaid
flowchart TD
    A[Windows et PowerShell] --> B[Docker Desktop et WSL2]
    B --> C[Spark Master]
    C --> D[Spark Worker 1]
    C --> E[Spark Worker 2]
    F[Donnees locales] --- C
    F --- D
    F --- E
    C --> G[Resultats CSV et Parquet]
    G --> H[Visualisations Matplotlib]
```

| Composant | Configuration |
|---|---|
| Apache Spark | 3.5.7 |
| Image Docker | apache/spark:3.5.7 |
| Java dans Docker | Java 11 |
| Python dans Docker | 3.8.10 observé |
| Mode de déploiement | Standalone |
| Nombre de workers | 2 |
| Adresse du Master | spark://spark-master:7077 |
| Interface Master | http://localhost:8080 |
| Interface Worker 1 | http://localhost:8091 |
| Interface Worker 2 | http://localhost:8082 |

## 6. Prérequis

Installer :

- Docker Desktop avec WSL2.
- Git.
- Python 3.
- Visual Studio Code, recommandé.

Apache Spark est fourni par l'image Docker.
Une installation locale supplémentaire de Spark n'est pas obligatoire.

L'environnement Python Windows est utilisé pour les visualisations.

## 7. Installation du projet

Cloner le dépôt privé avec un compte GitHub autorisé :

```powershell
git clone https://github.com/SAFIYAMAGH/CineReco.git
cd CineReco
git fetch origin
git switch feature/sparksql
```

Créer les dossiers nécessaires :

```powershell
New-Item -ItemType Directory -Force -Path data/raw,data/processed,results,docs,config
```

Créer l'environnement Python local :

```powershell
py -3 -m venv .venv
.\.venv\Scripts\python.exe -m pip install pandas matplotlib
```

Pour bénéficier également de PySpark dans Visual Studio Code :

```powershell
.\.venv\Scripts\python.exe -m pip install pyspark==3.5.7
```

Cette dernière installation est facultative pour les traitements
exécutés dans Docker.

## 8. Datasets

Source officielle :

https://grouplens.org/datasets/movielens/

### MovieLens latest-small

Téléchargement alternatif utilisé pendant le développement :

https://www.kaggle.com/datasets/grouplens/movielens-latest-small

Extraire les fichiers dans :

```text
data/raw/ml-latest-small/
```

### MovieLens 25M

Page officielle :

https://grouplens.org/datasets/movielens/25m/

Téléchargement :

https://files.grouplens.org/datasets/movielens/ml-25m.zip

Extraire les fichiers dans :

```text
data/raw/ml-25m/
```

### Volumes validés

| Indicateur | Latest-small | MovieLens 25M |
|---|---:|---:|
| Évaluations | 100 836 | 25 000 095 |
| Films | 9 742 | 62 423 |
| Utilisateurs | 610 | 162 541 |
| Annotations utilisateurs | 3 683 | 1 093 360 |
| Liens externes | 9 742 | 62 423 |
| Scores Tag Genome | Non disponible | 15 584 448 |
| Tags Genome | Non disponible | 1 128 |
| Films couverts par Genome | Non disponible | 13 816 |

### Fichiers attendus

```text
data/raw/
├── ml-latest-small/
│   ├── ratings.csv
│   ├── movies.csv
│   ├── tags.csv
│   ├── links.csv
│   └── README.txt
└── ml-25m/
    ├── ratings.csv
    ├── movies.csv
    ├── tags.csv
    ├── links.csv
    ├── genome-scores.csv
    ├── genome-tags.csv
    └── README.txt
```

Les données brutes ne sont pas publiées sur GitHub.

Chaque membre doit télécharger les datasets et respecter
les conditions d'utilisation indiquées par GroupLens.

## 9. Structure du projet

```text
CineReco/
├── docker-compose.yml
├── README.md
├── .gitignore
├── data/
│   ├── raw/
│   └── processed/
├── src/
│   └── sql/
│       ├── test_spark.py
│       ├── 01_load_data.py
│       ├── 02_data_quality.py
│       ├── 03_clean_data.py
│       ├── 04_validate_parquet.py
│       ├── 05_rating_distribution.py
│       ├── 06_popularity_long_tail.py
│       ├── 07_user_bias.py
│       ├── 08_temporal_analysis.py
│       ├── 09_visualizations.py
│       ├── 10_extract_movie_year.py
│       ├── 11_explode_genres.py
│       ├── 12_best_movies_by_genre.py
│       ├── 13_best_movies_by_decade.py
│       ├── 14_tags_analysis.py
│       ├── 15_advanced_visualizations.py
│       ├── 16_temporal_split.py
│       ├── 17_split_visualizations.py
│       ├── 18_prepare_tag_genome.py
│       ├── 19_tag_genome_analysis.py
│       └── 20_genome_visualizations.py
├── results/
│   ├── sql/
│   │   ├── ml-latest-small/
│   │   └── ml-25m/
│   └── figures/
│       ├── ml-latest-small/
│       └── ml-25m/
├── docs/
└── config/
```

Les dossiers et modules des autres membres seront intégrés
progressivement au dépôt collectif.

## 10. Démarrage du cluster Spark

Démarrer Docker Desktop, puis exécuter :

```powershell
docker compose up -d
docker compose ps
```

Ouvrir l'interface :

http://localhost:8080

Vérifier que les deux workers sont actifs.

### Configuration standard

- 2 cores par worker.
- 2 Go de mémoire par worker.
- 4 cores disponibles au total.

Cette configuration a été utilisée pour latest-small.

### Configuration optimisée pour MovieLens 25M

La configuration suivante a été validée sur un poste disposant
d'environ 32 Go de RAM et de 8 processeurs logiques.

Créer un fichier local docker-compose.25m.yml :

```yaml
services:
  spark-worker-1:
    environment:
      SPARK_WORKER_CORES: "3"
      SPARK_WORKER_MEMORY: "4g"

  spark-worker-2:
    environment:
      SPARK_WORKER_CORES: "3"
      SPARK_WORKER_MEMORY: "4g"
```

Exclure ce fichier de Git localement :

```powershell
Add-Content -Path ".git/info/exclude" -Value "docker-compose.25m.yml"
```

Démarrer le cluster optimisé :

```powershell
docker compose -f docker-compose.yml -f docker-compose.25m.yml up -d
```

Ressources disponibles :

- 2 workers.
- 6 cores au total.
- 8 Go de mémoire allouable aux executors.

Adapter cette configuration aux ressources de chaque ordinateur.
La configuration commune docker-compose.yml reste inchangée.

## 11. Test du cluster

Avec latest-small et la configuration standard :

```powershell
docker exec cinereco-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.sql.shuffle.partitions=4 --executor-memory 1g --executor-cores 1 --total-executor-cores 4 /opt/cinereco/src/sql/test_spark.py
```

Le script doit se terminer avec le message TEST TERMINE.

## 12. Scripts SparkSQL

| Script | Fonction |
|---|---|
| 01_load_data.py | Chargement CSV avec schémas explicites |
| 02_data_quality.py | Contrôle qualité, valeurs manquantes et doublons |
| 03_clean_data.py | Nettoyage et sauvegarde Parquet |
| 04_validate_parquet.py | Validation des tables préparées |
| 05_rating_distribution.py | Distribution des évaluations |
| 06_popularity_long_tail.py | Popularité et concentration des évaluations |
| 07_user_bias.py | Biais des utilisateurs |
| 08_temporal_analysis.py | Évolution temporelle |
| 09_visualizations.py | Graphiques exploratoires |
| 10_extract_movie_year.py | Extraction des années et décennies |
| 11_explode_genres.py | Transformation des genres en associations film-genre |
| 12_best_movies_by_genre.py | Classement par genre avec Window Functions |
| 13_best_movies_by_decade.py | Classement par décennie |
| 14_tags_analysis.py | Normalisation et analyse des annotations |
| 15_advanced_visualizations.py | Graphiques avancés |
| 16_temporal_split.py | Découpage chronologique et Cold Start |
| 17_split_visualizations.py | Graphiques du découpage |
| 18_prepare_tag_genome.py | Préparation et validation du Tag Genome |
| 19_tag_genome_analysis.py | Analyse du Genome et création des vecteurs |
| 20_genome_visualizations.py | Graphiques du Tag Genome |

Les scripts 18 à 20 sont réservés à MovieLens 25M.

Les scripts 09, 15, 17 et 20 sont exécutés sous Windows.
Les autres scripts sont exécutés avec spark-submit dans Docker.

## 13. Reproduire les traitements

### Configuration PowerShell

Choisir le dataset :

```powershell
$dataset = "ml-25m"
```

Ou, pour le développement :

```powershell
$dataset = "ml-latest-small"
```

Démarrer au préalable le cluster correspondant.

Définir la fonction suivante dans PowerShell :

```powershell
function Invoke-CineRecoSql {

    param(
        [string]$Script,
        [int]$MinVotes = 0
    )

    if ($dataset -eq "ml-25m") {
        $partitions = 48
        $driverMemory = "2g"
        $executorMemory = "4g"
        $executorCores = 3
        $totalCores = 6
    }
    else {
        $partitions = 4
        $driverMemory = "1g"
        $executorMemory = "1g"
        $executorCores = 1
        $totalCores = 4
    }

    $arguments = @($dataset)

    if ($MinVotes -gt 0) {
        $arguments += "$MinVotes"
    }

    docker exec cinereco-spark-master `
        /opt/spark/bin/spark-submit `
        --master spark://spark-master:7077 `
        --deploy-mode client `
        --conf spark.driver.host=spark-master `
        --conf spark.driver.bindAddress=0.0.0.0 `
        --conf "spark.sql.shuffle.partitions=$partitions" `
        --driver-memory $driverMemory `
        --executor-memory $executorMemory `
        --executor-cores $executorCores `
        --total-executor-cores $totalCores `
        "/opt/cinereco/src/sql/$Script" `
        @arguments

    if ($LASTEXITCODE -ne 0) {
        throw "Echec du script $Script"
    }
}
```

Cette fonction évite de répéter la commande spark-submit.

Les ressources doivent correspondre à celles du cluster démarré.

### Phase A — Préparation

```powershell
Invoke-CineRecoSql "01_load_data.py"
Invoke-CineRecoSql "02_data_quality.py"
Invoke-CineRecoSql "03_clean_data.py"
Invoke-CineRecoSql "04_validate_parquet.py"
```

### Phase B — Exploration

```powershell
Invoke-CineRecoSql "05_rating_distribution.py"
Invoke-CineRecoSql "06_popularity_long_tail.py"
Invoke-CineRecoSql "07_user_bias.py"
Invoke-CineRecoSql "08_temporal_analysis.py"

.\.venv\Scripts\python.exe .\src\sql\09_visualizations.py $dataset
```

### Phase C — Analyses avancées

```powershell
Invoke-CineRecoSql "10_extract_movie_year.py"
Invoke-CineRecoSql "11_explode_genres.py"

$minVotes = 20

if ($dataset -eq "ml-25m") {
    $minVotes = 100
}

Invoke-CineRecoSql "12_best_movies_by_genre.py" $minVotes
Invoke-CineRecoSql "13_best_movies_by_decade.py" $minVotes
Invoke-CineRecoSql "14_tags_analysis.py"

.\.venv\Scripts\python.exe .\src\sql\15_advanced_visualizations.py $dataset
```

Les seuils minimaux de 20 et 100 évaluations sont utilisés
pour réduire l'influence des films ayant très peu de notes.

Ils constituent des choix méthodologiques du projet.

### Phase D — Tag Genome

Uniquement pour MovieLens 25M :

```powershell
if ($dataset -eq "ml-25m") {

    Invoke-CineRecoSql "18_prepare_tag_genome.py"
    Invoke-CineRecoSql "19_tag_genome_analysis.py"

    .\.venv\Scripts\python.exe .\src\sql\20_genome_visualizations.py $dataset
}
```

### Phase E — Découpage chronologique

```powershell
Invoke-CineRecoSql "16_temporal_split.py"

.\.venv\Scripts\python.exe .\src\sql\17_split_visualizations.py $dataset
```

Exécuter les phases dans l'ordre et vérifier la réussite
de chaque script avant de poursuivre.

Les CSV détaillés nécessaires à certaines visualisations
doivent être régénérés localement.

## 14. Principaux résultats SparkSQL

### Distribution des évaluations

| Indicateur | MovieLens 25M |
|---|---:|
| Note moyenne | 3,5339 |
| Médiane approximative | 3,5 |
| Note minimale | 0,5 |
| Note maximale | 5 |
| Notes positives | 49,81 % |
| Notes intermédiaires | 37,35 % |
| Notes négatives | 12,84 % |

![Distribution des notes](results/figures/ml-25m/rating_distribution.png)

### Long Tail

La popularité des films est fortement déséquilibrée.

- Les 1 % de films les plus populaires concentrent 48,95 % des notes.
- Les 10 % les plus populaires concentrent 94,55 % des notes.
- Les 20 % les plus populaires concentrent 98,43 % des notes.
- 3 376 films ne disposent d'aucune évaluation.
- 28 840 films disposent seulement de 1 à 5 évaluations.

Cette concentration constitue un risque de biais de popularité
pour les systèmes de recommandation.

![Long Tail](results/figures/ml-25m/popularity_long_tail.png)

![Concentration](results/figures/ml-25m/popularity_concentration.png)

### Biais des utilisateurs

Deux méthodes sont comparées :

1. Biais simple : moyenne utilisateur moins moyenne globale.
2. Biais ajusté : comparaison aux notes des autres utilisateurs
   sur les mêmes films.

| Profil | Méthode simple | Méthode ajustée |
|---|---:|---:|
| Neutre | 69,67 % | 76,42 % |
| Indulgent | 22,18 % | 15,18 % |
| Sévère | 8,15 % | 8,38 % |
| Données insuffisantes | 0 % | 0,02 % |

Seuils exploratoires : -0,5 et +0,5.

La méthode ajustée utilise au moins cinq autres évaluations
par film et vingt évaluations comparables par utilisateur.

![Biais utilisateurs](results/figures/ml-25m/user_bias_distribution.png)

### Analyse temporelle

La période étudiée s'étend du 9 janvier 1995
au 21 novembre 2019.

L'année 2016 présente le plus grand nombre d'évaluations :

1 757 440 notes.

![Evolution temporelle](results/figures/ml-25m/temporal_annual.png)

### Extraction des années et des genres

- 62 011 films avec année extraite.
- 412 films sans année extraite.
- Taux d'extraction : 99,34 %.
- 19 genres réels.
- 107 245 associations film-genre réelles.
- 5 062 films sans genre renseigné.

Les associations film-genre sont conservées sous forme
multilabel. Un film peut appartenir à plusieurs genres.

![Genres](results/figures/ml-25m/genre_distribution.png)

### Classements avancés

Les classements utilisent les fonctions SQL :

- GROUP BY
- AVG
- COUNT
- ROW_NUMBER
- DENSE_RANK
- PARTITION BY

Sur MovieLens 25M, seuls les films ayant au moins
100 évaluations sont retenus dans ces classements.

Les résultats couvrent les 19 genres et 12 décennies
éligibles.

![Meilleurs films par genre](results/figures/ml-25m/genre_best_movies.png)

![Meilleurs films par decennie](results/figures/ml-25m/decade_best_movies.png)

### Annotations utilisateurs

- 1 093 360 annotations conservées.
- 73 051 tags distincts avant normalisation.
- 65 413 tags distincts après normalisation.
- 14 592 utilisateurs contributeurs.
- 45 251 films annotés.
- Couverture du catalogue : 72,49 %.

![Tags](results/figures/ml-25m/tag_top30.png)

## 15. Exploitation du Tag Genome

Le Tag Genome représente les films par des scores
de pertinence compris entre 0 et 1.

Les contrôles qualité ont confirmé :

- 15 584 448 scores valides.
- 1 128 tags standardisés.
- 13 816 films couverts.
- Aucun couple film-tag dupliqué.
- Aucun identifiant orphelin.
- Aucun vecteur incomplet.

Chaque film couvert possède exactement 1 128 caractéristiques.

| Indicateur | Valeur |
|---|---:|
| Couverture du catalogue | 22,13 % |
| Couverture des évaluations historiques | 98,70 % |
| Films sans Genome | 48 607 |
| Score moyen | 0,116368 |
| Scores inférieurs à 0,2 | 82,87 % |

![Couverture Genome](results/figures/ml-25m/genome_coverage_comparison.png)

![Distribution Genome](results/figures/ml-25m/genome_score_distribution.png)

Exemple de profil de contenu :

![Matrix](results/figures/ml-25m/genome_profile_matrix.png)

### Vecteurs pour SparkML

La table genome_vectors contient :

| Colonne | Type |
|---|---|
| movieId | Integer |
| genome_features | Array Double |

Les caractéristiques sont ordonnées par tagId croissant.

Exemple de conversion en vecteur SparkML :

```python
from pyspark.ml.functions import array_to_vector

vectors = spark.read.parquet(
    "/opt/cinereco/data/processed/ml-25m/genome_vectors"
)

vectors = vectors.withColumn(
    "features",
    array_to_vector("genome_features")
)
```

Ces vecteurs peuvent servir au calcul de similarité cosinus
ou à un regroupement de films basé sur leur contenu.

Le modèle de recommandation hybride appartient au module SparkML.

## 16. Découpage chronologique

La stratégie implémentée utilise un découpage global
approximativement égal à 70 % Train, 15 % Validation
et 15 % Test.

Les observations partageant un même timestamp
ne sont pas séparées entre plusieurs ensembles.

### Résultats MovieLens 25M

| Ensemble | Évaluations | Pourcentage |
|---|---:|---:|
| Train | 17 499 703 | 69,9985 % |
| Validation | 3 748 942 | 14,9957 % |
| Test | 3 751 450 | 15,0057 % |
| Total | 25 000 095 | 100 % |

### Seuils de référence

| Frontière | Timestamp Unix | Date UTC |
|---|---:|---|
| Fin Train | 1421927018 | 2015-01-22 11:43:38 |
| Fin Validation | 1490300327 | 2017-03-23 20:18:47 |

Règles :

- Train : timestamp <= 1421927018
- Validation : 1421927018 < timestamp <= 1490300327
- Test : timestamp > 1490300327

Pour latest-small, les seuils de référence sont :

- Fin Train : 1376822796
- Fin Validation : 1479542662

Le script utilise des quantiles approximatifs pour déterminer
les frontières. Pour une comparaison strictement identique
entre les modules, les seuils de référence doivent être
partagés et respectés par tous les membres.

![Decoupage](results/figures/ml-25m/split_distribution.png)

![Chronologie](results/figures/ml-25m/split_timeline.png)

## 17. Analyse du Cold Start

Les profils sont définis relativement aux utilisateurs
et films présents dans Train.

| Profil | Validation | Test |
|---|---:|---:|
| Warm Start | 9,7538 % | 4,8550 % |
| Nouvel utilisateur | 83,3636 % | 76,9685 % |
| Nouveau film | 1,7582 % | 2,9289 % |
| Les deux inconnus | 5,1245 % | 15,2475 % |

![Cold Start](results/figures/ml-25m/split_cold_start.png)

Le Cold Start représente environ 95,15 % des évaluations Test.

Un modèle ALS entraîné uniquement sur Train ne peut donc
pas produire directement des prédictions pour la majorité
des observations Test.

Il est nécessaire de mesurer :

- RMSE sur les prédictions disponibles.
- Couverture des prédictions.
- Performances des stratégies de remplacement.
- Performances globales du système hybride.

Si le modèle final est réentraîné sur Train et Validation,
les profils Cold Start doivent être recalculés.

## 18. Contrat de données pour les autres modules

### Conventions communes

- userId : Integer.
- movieId : Integer.
- rating : Double.
- timestamp : Long, timestamp Unix en secondes.
- Fuseau horaire : UTC.
- Format des données préparées : Parquet.
- Conservation des identifiants originaux MovieLens.

### Tables disponibles

Les chemins ci-dessous sont relatifs à :

```text
/opt/cinereco/data/processed/ml-25m/
```

| Table | Utilisation |
|---|---|
| ratings | Évaluations nettoyées |
| movies | Catalogue original |
| tags | Annotations nettoyées |
| links | Identifiants externes |
| movies_enriched | Titres, années et décennies |
| movie_genres | Associations film-genre |
| tags_normalized | Annotations normalisées |
| genome_scores | Scores de pertinence |
| genome_tags | Dictionnaire des tags Genome |
| genome_vectors | Caractéristiques de contenu |
| ratings_split/train | Entraînement SparkML |
| ratings_split/validation | Optimisation SparkML |
| ratings_split/test | Évaluation finale |

### Exemple de lecture

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("CineReco-Consumer") \
    .getOrCreate()

base = "/opt/cinereco/data/processed/ml-25m/"

train = spark.read.parquet(base + "ratings_split/train")
validation = spark.read.parquet(base + "ratings_split/validation")
test = spark.read.parquet(base + "ratings_split/test")

movies = spark.read.parquet(base + "movies_enriched")
vectors = spark.read.parquet(base + "genome_vectors")
```

Les tables Parquet ne sont pas stockées sur GitHub.

Chaque membre doit reproduire les traitements nécessaires
avant d'utiliser ces tables.

Pour une évaluation prédictive sans fuite temporelle,
les caractéristiques dérivées des évaluations doivent être
calculées uniquement avec les données d'entraînement.

## 19. Résultats et livrables SparkSQL

| Livrable | Latest-small | MovieLens 25M | Total |
|---|---:|---:|---:|
| Ensembles CSV locaux | 50 | 58 | 108 |
| Ensembles CSV publiés | 50 | 49 | 99 |
| Graphiques PNG | 33 | 42 | 75 |
| Tables Parquet locales | 10 | 13 | 23 |

Le module comprend 20 scripts de traitement et de
visualisation, ainsi qu'un script de test du cluster.

Les résultats sont accessibles dans :

```text
results/sql/
results/figures/
```

Les fichiers détaillés exclus de Git restent reproductibles
localement à partir des scripts.

## 20. Limites méthodologiques

- La popularité des films est fortement déséquilibrée.
- Le découpage chronologique global génère un Cold Start élevé.
- Le Tag Genome couvre seulement 22,13 % du catalogue.
- Les scores Genome peuvent intégrer des informations
  postérieures aux frontières d'entraînement.
- Les statistiques exploratoires calculées sur tout le dataset
  ne doivent pas être utilisées directement pour entraîner ALS.
- Certains films ne disposent pas d'année ou de genre renseigné.
- Les années sont extraites des titres sans validation externe.
- Le catalogue contient également certaines séries.
- Les annotations sont influencées par des contributeurs
  particulièrement actifs.
- Les seuils de classement peuvent favoriser les films populaires.
- Les années temporelles aux extrémités de la période sont partielles.
- La vérification MD5 de l'archive 25M reste non confirmée.

Les résultats latest-small publiés initialement ont été obtenus
avant l'amélioration du traitement des guillemets CSV.
Une régénération peut modifier certains résultats liés aux titres.

Le Tag Genome doit être présenté comme une source de contenu
avec un risque de fuite temporelle lors de l'évaluation.

## 21. Collaboration GitHub

Branches :

```text
main
feature/sparksql
feature/sparkml
feature/graphx-streaming
```

Mettre à jour une branche locale :

```powershell
git fetch origin
git status
git pull --ff-only
```

Chaque membre effectue ses commits sur sa propre branche.

Ne pas publier :

- Les datasets bruts.
- Les tables Parquet.
- Les environnements virtuels.
- Les checkpoints volumineux.
- Les fichiers techniques Spark.
- Les configurations Docker personnelles.
- Les résultats détaillés exclus par .gitignore.

Les modifications sont intégrées par Pull Request
après validation collective.

## 22. État d'avancement

### SparkSQL — Validé

- [x] Configuration Docker Compose.
- [x] Cluster Spark Standalone.
- [x] Chargement des deux datasets.
- [x] Contrôle qualité.
- [x] Nettoyage et préparation Parquet.
- [x] Exploration des évaluations.
- [x] Analyse Long Tail.
- [x] Analyse des biais utilisateurs.
- [x] Analyse temporelle.
- [x] Extraction des années.
- [x] Explosion des genres.
- [x] Classements avancés.
- [x] Analyse des tags.
- [x] Tag Genome.
- [x] Création des vecteurs de contenu.
- [x] Découpage chronologique.
- [x] Analyse du Cold Start.
- [x] Génération des 75 graphiques.
- [x] Audit du nombre de fichiers.
- [x] Publication GitHub de la partie SparkSQL.

### Intégration et livrables collectifs

- [ ] Validation collective des conventions.
- [ ] Confirmation des résultats SparkML et ALS.
- [ ] Confirmation des résultats GraphX.
- [ ] Confirmation des résultats Spark Streaming.
- [ ] Intégration des branches.
- [ ] Rapport final.
- [ ] Présentation et démonstration.

Les tâches des autres membres ne sont pas déclarées terminées
sans vérification de leur avancement.

## 23. Livrables finaux attendus

- Rapport d'exploration et visualisations.
- Modèle ALS sauvegardé.
- Comparaison des hyperparamètres.
- RMSE, Precision@K, NDCG@K et couverture.
- Fonction recommande(utilisateur, N).
- Gestion du Cold Start.
- Recommandation basée sur le contenu.
- Application Spark Streaming.
- Étude des communautés GraphX.
- Rapport final de 15 à 20 pages.
- Présentation et démonstration.
- Documentation de reproduction.

## 24. Références

- GroupLens MovieLens :
  https://grouplens.org/datasets/movielens/

- MovieLens 25M :
  https://grouplens.org/datasets/movielens/25m/

- Apache Spark 3.5.7 :
  https://spark.apache.org/docs/3.5.7/

- Documentation Docker :
  https://docs.docker.com/

- Harper, F. M. et Konstan, J. A. (2015).
  The MovieLens Datasets: History and Context.
  DOI: 10.1145/2827872

Les conditions d'utilisation des datasets figurent
dans les fichiers README.txt distribués par GroupLens.

---

CinéReco — Projet académique Big Data

Apache Spark | SparkSQL | SparkML | GraphX | Spark Streaming
