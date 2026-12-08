"""Vérifie que Spark lit la couche bronze sur S3 : schéma, nombre de lignes, premiers constats qualité.

Usage (terminal du service vscode-pyspark, à la racine du repo) :
    PYTHONPATH=src python src/check_bronze.py
"""

from datetime import datetime

from projet_bigdata.spark_session import bucket_name, build_spark, layer_uri
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

EXPECTED_ROWS = {"caracteristiques-2018.csv": 57_783, "departements-region.csv": 101}
# Le fichier 2018 de data.gouv est encodé en ISO-8859-1 (« général » serait illisible en UTF-8).
ENCODINGS = {"caracteristiques-2018.csv": "ISO-8859-1", "departements-region.csv": "UTF-8"}


def read_bronze(spark: SparkSession, filename: str) -> DataFrame:
    """Lecture brute : tout en string, le typage se fera en silver."""
    return (
        spark.read.option("header", "true")
        .option("encoding", ENCODINGS[filename])
        .option("inferSchema", "false")
        .csv(f"{layer_uri('bronze')}/{filename}")
    )


def main() -> None:
    print(f"{datetime.now():%Y-%m-%d %H:%M:%S} - bucket s3a://{bucket_name()}")
    spark = build_spark("check-bronze")
    print(f"Spark {spark.version}")

    for filename, expected in EXPECTED_ROWS.items():
        df = read_bronze(spark, filename)
        rows = df.count()
        print(f"\n{filename} : {rows} lignes, {len(df.columns)} colonnes")
        df.printSchema()
        if rows != expected:
            raise ValueError(f"{filename} : {rows} lignes lues, {expected} attendues")

    accidents = read_bronze(spark, "caracteristiques-2018.csv")
    print("Valeurs nulles par colonne (caracteristiques-2018) :")
    accidents.select(
        [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in accidents.columns]
    ).show(vertical=True)
    print("Codes département les plus fréquents (format 2018 : code x10, ex. 590 = Nord) :")
    accidents.groupBy("dep").count().orderBy(F.desc("count")).show(5)
    spark.stop()


if __name__ == "__main__":
    main()
