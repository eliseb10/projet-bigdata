from datetime import datetime
from pyspark.sql import functions as F
from projet_bigdata.spark_session import bucket_name, build_spark, layer_uri

def main() -> None:
    print(f"=== EXECUTION PIPELINE SPARK ({datetime.now():%Y-%m-%d %H:%M:%S}) ===")
    print(f"Namespace / Bucket : {bucket_name()}")
    spark = build_spark("accidents-silver-gold")

    raw_accidents = (
        spark.read.option("header", "true")
        .option("encoding", "ISO-8859-1")
        .option("inferSchema", "false")
        .csv(f"{layer_uri('bronze')}/caracteristiques-2018.csv")
    )

    raw_dep = (
        spark.read.option("header", "true")
        .option("encoding", "UTF-8")
        .option("inferSchema", "false")
        .csv(f"{layer_uri('bronze')}/departements-region.csv")
    )

    malformed_lat = raw_accidents.filter(
        F.col("lat").isNotNull() & F.expr("try_cast(lat as double)").isNull()
    ).count()
    print(f"Anomalie detectee - Lignes avec latitude malformee/decalee (ex: 'M') : {malformed_lat}")

    silver_accidents = (
        raw_accidents
        .withColumn("annee", F.lit(2018))
        .withColumn("mois", F.expr("try_cast(mois as int)"))
        .withColumn("jour", F.expr("try_cast(jour as int)"))
        .withColumn("heure_str", F.lpad(F.col("hrmn"), 4, "0"))
        .withColumn(
            "date_heure",
            F.expr(
                "try_to_timestamp(concat('2018-', lpad(mois, 2, '0'), '-', lpad(jour, 2, '0'), ' ', substring(heure_str, 1, 2), ':', substring(heure_str, 3, 2), ':00'), 'yyyy-MM-dd HH:mm:ss')"
            )
        )
        .withColumn(
            "code_departement",
            F.when(F.col("dep").isNull(), F.lit(None))
            .when((F.length("dep") == 3) & F.col("dep").endswith("0"), F.substring("dep", 1, 2))
            .when((F.length("dep") == 2) & F.col("dep").endswith("0"), F.lpad(F.substring("dep", 1, 1), 2, "0"))
            .otherwise(F.col("dep"))
        )
        .withColumn(
            "lat_num", F.expr("try_cast(lat as double)")
        )
        .withColumn(
            "long_num", F.expr("try_cast(long as double)")
        )
        .withColumn(
            "latitude",
            F.when(F.col("lat_num").isNotNull() & (F.col("lat_num") != 0), F.col("lat_num") / 100000.0)
            .otherwise(F.lit(None))
        )
        .withColumn(
            "longitude",
            F.when(F.col("long_num").isNotNull() & (F.col("long_num") != 0), F.col("long_num") / 100000.0)
            .otherwise(F.lit(None))
        )
        .withColumn(
            "conditions_meteo",
            F.when(F.col("atm") == "1", "Normale")
            .when(F.col("atm") == "2", "Pluie legere")
            .when(F.col("atm") == "3", "Pluie forte")
            .when(F.col("atm") == "4", "Neige - grele")
            .when(F.col("atm") == "5", "Brouillard - fumee")
            .when(F.col("atm") == "6", "Vent fort - tempete")
            .when(F.col("atm") == "7", "Temps eblouissant")
            .when(F.col("atm") == "8", "Temps couvert")
            .when(F.col("atm") == "9", "Autre")
            .otherwise("Non renseigne")
        )
        .withColumn(
            "luminosite",
            F.when(F.col("lum") == "1", "Plein jour")
            .when(F.col("lum") == "2", "Crepuscule ou aube")
            .when(F.col("lum") == "3", "Nuit sans eclairage")
            .when(F.col("lum") == "4", "Nuit eclairage non allume")
            .when(F.col("lum") == "5", "Nuit eclairage allume")
            .otherwise("Non renseigne")
        )
        .withColumn(
            "en_agglomeration",
            F.when(F.col("agg") == "2", F.lit(True)).otherwise(F.lit(False))
        )
        .withColumn(
            "adresse",
            F.trim(F.regexp_replace(F.col("adr"), r"\s+", " "))
        )
        .select(
            F.col("Num_Acc").cast("string").alias("accident_id"),
            "date_heure",
            "annee",
            "mois",
            "jour",
            "code_departement",
            "adresse",
            "latitude",
            "longitude",
            "conditions_meteo",
            "luminosite",
            "en_agglomeration"
        )
        .dropDuplicates(["accident_id"])
    )

    silver_path = f"{layer_uri('silver')}/accidents.parquet"
    silver_accidents.write.mode("overwrite").parquet(silver_path)
    print(f"Silver ecrite : {silver_accidents.count()} lignes -> {silver_path}")

    dep_clean = raw_dep.select(
        F.col("num_dep").alias("code_departement"),
        F.col("dep_name").alias("nom_departement"),
        F.col("region_name").alias("nom_region")
    )

    joined = silver_accidents.join(dep_clean, on="code_departement", how="left")
    unmatched = joined.filter(F.col("nom_region").isNull()).count()
    print(f"Lignes sans region associee apres jointure : {unmatched}")

    gold_meteo = (
        joined
        .withColumn("nom_region", F.coalesce(F.col("nom_region"), F.lit("Non renseignee / DOM")))
        .groupBy("nom_region", "conditions_meteo", "luminosite", "en_agglomeration")
        .agg(F.count("accident_id").alias("nombre_accidents"))
        .orderBy(F.desc("nombre_accidents"))
    )

    gold_dep = (
        joined
        .withColumn("nom_region", F.coalesce(F.col("nom_region"), F.lit("Non renseignee / DOM")))
        .withColumn("nom_departement", F.coalesce(F.col("nom_departement"), F.lit("Inconnu")))
        .groupBy("code_departement", "nom_departement", "nom_region")
        .agg(
            F.count("accident_id").alias("total_accidents"),
            F.sum(F.when(F.col("luminosite") == "Nuit sans eclairage", 1).otherwise(0)).alias("accidents_nuit_sans_eclairage")
        )
        .withColumn(
            "pct_nuit_sans_eclairage",
            F.round((F.col("accidents_nuit_sans_eclairage") / F.col("total_accidents")) * 100.0, 2)
        )
        .orderBy(F.desc("total_accidents"))
    )

    gold_meteo_path = f"{layer_uri('gold')}/kpi_accidents_region_meteo.parquet"
    gold_dep_path = f"{layer_uri('gold')}/kpi_accidents_departement.parquet"

    gold_meteo.write.mode("overwrite").parquet(gold_meteo_path)
    gold_dep.write.mode("overwrite").parquet(gold_dep_path)

    print("\n--- TOP 10 : Accidents par Region / Meteo / Luminosite (Gold) ---")
    gold_meteo.show(10, truncate=False)

    print("\n--- TOP 10 : Departements les plus touches (Gold) ---")
    gold_dep.show(10, truncate=False)

    spark.stop()
    print("PIPELINE SPARK TERMINE AVEC SUCCES.")

if __name__ == "__main__":
    main()
