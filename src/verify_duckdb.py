"""Vérification indépendante du pipeline Spark avec DuckDB, directement sur S3.

Usage (terminal vscode-pyspark, racine du repo, clés S3 valides dans l'environnement) :
    eval "$(aws configure export-credentials --profile default --format env)"
    python3 src/verify_duckdb.py
"""

import os
import time

import duckdb

bucket = os.environ.get("LAB_BUCKET_NAME", os.environ["KUBERNETES_NAMESPACE"])

con = duckdb.connect()
# Le CSV 2018 mélange Latin-1 et CP850 : DuckDB le refuse en 'latin-1' ("File is not latin-1
# encoded"). CP850 définit les 256 octets, donc la lecture passe ; seuls les accents Latin-1 sont
# mal décodés, ce qui ne change pas le comptage des lignes.
con.execute("INSTALL encodings; LOAD encodings;")
con.execute("""
  CREATE OR REPLACE SECRET s3_onyxia_connection (
    TYPE s3,
    PROVIDER credential_chain,
    ENDPOINT 's3.seaweedfs.adm.adaltas.cloud',
    REGION 'us-east-1',
    URL_STYLE 'path'
  );
""")

t0 = time.perf_counter()
res_csv = con.execute(f"""
  SELECT count(*) AS total_raw
  FROM read_csv('s3://{bucket}/project/bronze/caracteristiques-2018.csv',
                header=true, all_varchar=true, encoding='cp850')
""").fetchone()[0]
t_csv = time.perf_counter() - t0

t1 = time.perf_counter()
res_silver = con.execute(f"""
  SELECT count(*) AS total_silver
  FROM read_parquet('s3://{bucket}/project/silver/accidents.parquet/*.parquet')
""").fetchone()[0]
t_silver = time.perf_counter() - t1

paris_check = con.execute(f"""
  SELECT total_accidents, accidents_nuit_sans_eclairage, pct_nuit_sans_eclairage
  FROM read_parquet('s3://{bucket}/project/gold/kpi_accidents_departement.parquet/*.parquet')
  WHERE code_departement = '75'
""").fetchone()

total_gold = con.execute(f"""
  SELECT sum(total_accidents)
  FROM read_parquet('s3://{bucket}/project/gold/kpi_accidents_departement.parquet/*.parquet')
""").fetchone()[0]

print(f"Verification integrite - Bronze CSV : {res_csv} | Silver Parquet : {res_silver}")
assert res_csv == res_silver

print(f"Verification Gold : {total_gold}")
assert total_gold == res_silver

print(f"Paris (75) : {paris_check[0]} accidents, {paris_check[1]} nuit sans eclairage "
      f"({paris_check[2]}%)")
print(f"Benchmark S3 - CSV : {t_csv:.3f}s | Parquet : {t_silver:.3f}s")
print("VERIFICATION INDEPENDANTE DUCKDB REUSSIE.")
