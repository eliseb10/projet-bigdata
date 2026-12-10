"""Audit de qualité des données brutes (bronze) avec DuckDB.

Usage (racine du repo, après src/download_and_upload.py) : python3 src/audit_raw_data.py
"""

import tempfile
from pathlib import Path

import duckdb

RAW_CSV = Path("caracteristiques-2018.csv")
# Octets 0x80-0x9F : caractères de contrôle en Latin-1, mais accents en CP850 (DOS), ex. 0x82 = é.
C1_CONTROLS = {chr(code) for code in range(0x80, 0xA0)}


def to_utf8_copy(raw_csv: Path) -> tuple[Path, int]:
    """Décode en Latin-1 (accepte tous les octets) et compte les lignes à octets CP850.

    DuckDB refuse le fichier en `encoding='latin-1'` à cause de ces octets : on lui passe une copie UTF-8.
    """
    if not raw_csv.exists():
        raise FileNotFoundError(f"{raw_csv} absent : lancer d'abord src/download_and_upload.py")
    text = raw_csv.read_bytes().decode("latin-1")
    cp850_lines = sum(1 for line in text.splitlines() if C1_CONTROLS & set(line))
    utf8_csv = Path(tempfile.gettempdir()) / f"{raw_csv.stem}-utf8.csv"
    utf8_csv.write_text(text, encoding="utf-8", newline="")  # garde les \r\n d'origine
    return utf8_csv, cp850_lines


utf8_csv, cp850_lines = to_utf8_copy(RAW_CSV)

print("=== AUDIT DE QUALITÉ DES DONNÉES BRUTES (BRONZE) ===")
con = duckdb.connect()
con.execute(f"""
    CREATE TABLE raw_accidents AS
    SELECT * FROM read_csv('{utf8_csv.as_posix()}',
        header=true,
        all_varchar=true);
""")

total_rows = con.execute("SELECT count(*) FROM raw_accidents").fetchone()[0]
print(f"1. Nombre total d'accidents répertoriés en 2018 : {total_rows}")

gps_vides = con.execute(
    "SELECT count(*) FROM raw_accidents WHERE lat IS NULL OR lat = '' OR lat = '0'"
).fetchone()[0]
atm_inconnus = con.execute(
    "SELECT count(*) FROM raw_accidents WHERE atm IS NULL OR atm IN ('', '-1')"
).fetchone()[0]
adr_vides = con.execute(
    "SELECT count(*) FROM raw_accidents WHERE adr IS NULL OR trim(adr) = ''"
).fetchone()[0]

print("2. Anomalies détectées à nettoyer pour la couche Silver :")
print(f" - Coordonnées GPS manquantes ou à 0 : {gps_vides} lignes "
      f"({(gps_vides / total_rows) * 100:.1f}%)")
print(f" - Météo/Atmosphère non renseignée (-1 ou vide) : {atm_inconnus} lignes "
      f"({(atm_inconnus / total_rows) * 100:.1f}%)")
print(f" - Adresse textuelle manquante : {adr_vides} lignes "
      f"({(adr_vides / total_rows) * 100:.1f}%)")
print(f" - Encodage mixte Latin-1 / CP850 (accents DOS, ex. 0x82 = é) : {cp850_lines} lignes "
      f"({(cp850_lines / total_rows) * 100:.1f}%)")
print(" - Format de l'heure hrmn brut : format numérique entier (ex: 1505 pour 15:05)")
print(" - Département brut : suffixé par un zéro (ex: '590' pour le Nord 59)")
print("=====================================================")
