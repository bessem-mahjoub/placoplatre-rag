"""
Client Neo4j Aura via la Query API HTTP (port 443, HTTPS classique) —
alternative au driver Bolt (port 7687) qui est bloqué localement par
l'antivirus (cf. journal S1/S2).

Usage :
    python src/rag/neo4j_query_api.py
"""
import os
import sys
from pathlib import Path

import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(ROOT_DIR / ".env")

NEO4J_URI = os.getenv("NEO4J_URI", "")
NEO4J_USERNAME = os.getenv("NEO4J_USERNAME")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD")
NEO4J_DATABASE = os.getenv("NEO4J_DATABASE", "neo4j")

# neo4j+s://5fb53653.databases.neo4j.io -> 5fb53653.databases.neo4j.io
HOST = NEO4J_URI.replace("neo4j+s://", "").replace("neo4j://", "").rstrip("/")
INSTANCE_ID = HOST.split(".")[0]

QUERY_API_URL = f"https://{HOST}/db/{INSTANCE_ID}/query/v2"


def run_query(statement: str, parameters: dict | None = None) -> dict:
    resp = requests.post(
        QUERY_API_URL,
        json={"statement": statement, "parameters": parameters or {}},
        auth=(NEO4J_USERNAME, NEO4J_PASSWORD),
        headers={"Content-Type": "application/json"},
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()


def main() -> int:
    if not (NEO4J_URI and NEO4J_USERNAME and NEO4J_PASSWORD):
        print("[ERREUR] Variables NEO4J_* manquantes dans .env")
        return 1

    print(f"Requête via Query API HTTP : {QUERY_API_URL}")
    print(f"NEO4J_USERNAME = {NEO4J_USERNAME!r}")
    print(f"NEO4J_PASSWORD = {'*' * (len(NEO4J_PASSWORD) - 4) + NEO4J_PASSWORD[-4:] if NEO4J_PASSWORD else None!r} (longueur: {len(NEO4J_PASSWORD) if NEO4J_PASSWORD else 0})")

    try:
        result = run_query(
            "MATCH (n) RETURN labels(n)[0] AS type, count(*) AS n ORDER BY type"
        )
    except requests.exceptions.HTTPError as e:
        print(f"[ERREUR] Échec de la requête HTTP (status {e.response.status_code}).")
        print(f"Corps de la réponse : {e.response.text}")
        return 1
    except requests.exceptions.RequestException as e:
        print(f"[ERREUR] Échec de la requête HTTP.\n{e}")
        return 1

    print("[OK] Connexion réussie via HTTPS (Query API) !")
    fields = result["data"]["fields"]
    print(fields)
    for row in result["data"]["values"]:
        print(row)

    return 0


if __name__ == "__main__":
    sys.exit(main())
