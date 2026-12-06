"""
Test de connexion à l'instance Neo4j AuraDB (placoplatre-rag).

Usage:
    pip install -r src/rag/requirements.txt
    python src/rag/test_neo4j_connection.py
"""
import os
import sys
from pathlib import Path

from dotenv import load_dotenv
from neo4j import GraphDatabase, basic_auth
from neo4j.exceptions import ServiceUnavailable, AuthError

# Charge le .env à la racine du projet (2 niveaux au-dessus de src/rag/)
ROOT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(ROOT_DIR / ".env")

URI = os.getenv("NEO4J_URI")
USERNAME = os.getenv("NEO4J_USERNAME")
PASSWORD = os.getenv("NEO4J_PASSWORD")
DATABASE = os.getenv("NEO4J_DATABASE", "neo4j")


def main() -> int:
    missing = [name for name, val in [
        ("NEO4J_URI", URI), ("NEO4J_USERNAME", USERNAME), ("NEO4J_PASSWORD", PASSWORD)
    ] if not val]
    if missing:
        print(f"[ERREUR] Variables manquantes dans .env : {', '.join(missing)}")
        return 1

    print(f"Connexion à {URI} (db={DATABASE})...")
    driver = GraphDatabase.driver(URI, auth=basic_auth(USERNAME, PASSWORD))

    try:
        driver.verify_connectivity()
        print("[OK] Connectivité vérifiée.")

        with driver.session(database=DATABASE) as session:
            result = session.run(
                "RETURN 'placoplatre-rag' AS project, datetime() AS server_time"
            )
            record = result.single()
            print(f"[OK] Requête test exécutée : {dict(record)}")

            counts = session.run(
                "MATCH (n) RETURN count(n) AS node_count"
            ).single()
            print(f"[INFO] Nombre de nœuds actuellement dans la base : {counts['node_count']}")

        print("\nConnexion Neo4j AuraDB opérationnelle.")
        return 0

    except AuthError:
        print("[ERREUR] Authentification refusée — vérifie NEO4J_USERNAME / NEO4J_PASSWORD dans .env")
        return 1
    except ServiceUnavailable as e:
        print(f"[ERREUR] Instance injoignable — vérifie qu'elle est bien 'RUNNING' sur console.neo4j.io\n{e}")
        return 1
    finally:
        driver.close()


if __name__ == "__main__":
    sys.exit(main())
