"""
Exporte les tables de la couche Silver (Microsoft Fabric Lakehouse) vers
des fichiers Parquet locaux + une base DuckDB, pour servir de source à la
construction du Knowledge Graph Neo4j (S2).

Prérequis :
    - Capacité Fabric "fabricbessemmahjoub" à l'état RUNNING (portal.azure.com)
    - Authentifié via `az login`
    - pip install -r src/analytics/requirements.txt

Usage :
    python src/analytics/export_silver_to_local.py
"""
import os
import sys
from pathlib import Path

import duckdb
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fabric_onelake import get_credential, get_lakehouse_id, list_lakehouse_tables, read_delta_table

ROOT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(ROOT_DIR / ".env")

WORKSPACE_ID = os.getenv("FABRIC_WORKSPACE_ID")
SILVER_LAKEHOUSE_NAME = os.getenv("FABRIC_SILVER_LAKEHOUSE_NAME", "LH_Placoplatre_Silver")

DATA_SILVER_DIR = ROOT_DIR / "data" / "silver"
DUCKDB_PATH = ROOT_DIR / "duckdb" / "placoplatre_silver.duckdb"


def export_table(table_name: str, credential, lakehouse_id: str, con: duckdb.DuckDBPyConnection) -> None:
    print(f"\n--- Table Silver : {table_name} ---")
    df = read_delta_table(credential, WORKSPACE_ID, lakehouse_id, table_name)
    print(f"[OK] {len(df)} lignes, {len(df.columns)} colonnes")

    DATA_SILVER_DIR.mkdir(parents=True, exist_ok=True)
    parquet_path = DATA_SILVER_DIR / f"{table_name}.parquet"
    df.to_parquet(parquet_path, index=False)
    print(f"[OK] Parquet écrit : {parquet_path.relative_to(ROOT_DIR)}")

    con.register("df_tmp", df)
    con.execute(f'CREATE OR REPLACE TABLE silver_{table_name} AS SELECT * FROM df_tmp')
    con.unregister("df_tmp")

    schema = con.execute(f"DESCRIBE silver_{table_name}").fetchall()
    print("Schéma :")
    for col_name, col_type, *_ in schema:
        print(f"  - {col_name}: {col_type}")


def main() -> int:
    if not WORKSPACE_ID:
        print("[ERREUR] FABRIC_WORKSPACE_ID manquant dans .env")
        return 1

    try:
        credential = get_credential()
    except Exception as e:
        print(f"[ERREUR] Authentification Azure échouée. As-tu fait `az login` ?\n{e}")
        return 1

    try:
        lakehouse_id = get_lakehouse_id(credential, WORKSPACE_ID, SILVER_LAKEHOUSE_NAME)
        print(f"[OK] Lakehouse '{SILVER_LAKEHOUSE_NAME}' -> ID {lakehouse_id}")
    except Exception as e:
        print(f"[ERREUR] Impossible de retrouver le Lakehouse Silver.\n{e}")
        return 1

    try:
        tables = list_lakehouse_tables(credential, WORKSPACE_ID, lakehouse_id)
    except Exception as e:
        print(
            "[ERREUR] Impossible de lister les tables. Vérifie que la capacité "
            "Fabric 'fabricbessemmahjoub' est bien RUNNING sur portal.azure.com.\n"
            f"{e}"
        )
        return 1

    if not tables:
        print(f"[ATTENTION] Aucune table trouvée dans le Lakehouse '{SILVER_LAKEHOUSE_NAME}'.")
        return 1

    print(f"Tables Silver trouvées : {tables}")

    DUCKDB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(DUCKDB_PATH))

    failed = []
    for table_name in tables:
        try:
            export_table(table_name, credential, lakehouse_id, con)
        except Exception as e:
            print(f"[ERREUR] Échec export table '{table_name}': {e}")
            failed.append(table_name)

    con.close()

    print(f"\nBase DuckDB : {DUCKDB_PATH.relative_to(ROOT_DIR)}")
    print(f"Tables exportées : {len(tables) - len(failed)}/{len(tables)}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
