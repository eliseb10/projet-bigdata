# Projet Big Data : Analyse des accidents corporels de la route en France (2018)

## Auteurs
- Bonnuit Elise
- *(Nom du binôme)*

## Prérequis
- Cluster Kubernetes (Onyxia / service `vscode-pyspark`).
- Outils : Python 3.13, PySpark, DuckDB, AWS CLI, S3 (SeaweedFS).

## Dataset
- **Nom :** Bases de données annuelles des accidents corporels de la circulation routière (Année 2018).
- **URL :** [data.gouv.fr](https://www.data.gouv.fr/fr/datasets/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2023/)
- **Licence :** Licence Ouverte (Etalab).
- **Date de téléchargement :** Décembre 2026.
- **Taille totale brute :** ~4,64 Mo (strictement conforme à la limite de 1 Mo à 5 Mo).

## Problématique
Comment les facteurs environnementaux (luminosité, conditions atmosphériques, agglomération) influencent-ils la gravité et la distribution géographique des accidents de la route en France en 2018 ? Nous analysons les corrélations entre météo défavorable et taux d'accidents par région, tout en mesurant la robustesse de l'architecture Big Data (S3, Parquet, Spark vs DuckDB).

## Chemins S3 (Bucket et Préfixes)
- **Bucket principal :** `s3://user-e-bonnuit-ece/`
- **Données Brutes (Bronze) :** `s3://user-e-bonnuit-ece/project/bronze/`
- **Données Nettoyées (Silver) :** `s3://user-e-bonnuit-ece/project/silver/`
- **Données Agrégées (Gold) :** `s3://user-e-bonnuit-ece/project/gold/`

## Procédure de reproduction
1. Cloner le dépôt : `git clone https://github.com/eliseb10/projet-bigdata.git && cd projet-bigdata`
2. Configurer l'environnement S3 (via les détails du profil S3 d'Onyxia).
3. Lancer l'ingestion brute : `aws s3 cp ...` ou via le job K8s `kubectl apply -f k8s/job-ingest.yaml`.
4. Lancer le pipeline Spark (Bronze → Silver → Gold) : `uv run python src/spark_pipeline.py`.
5. Lancer la vérification indépendante DuckDB : `uv run python src/verify_duckdb.py`.
