"""
Charge le Knowledge Graph dans Neo4j Aura via la Query API HTTP
(même canal que le chatbot : le driver Bolt est bloqué sur ce PC).

Remplace le copier-coller du script dans Aura Query Studio, devenu
impraticable avec un volume de données plus important.

Étapes :
  1. (option --reset) vide la base : MATCH (n) DETACH DELETE n
  2. exécute une à une les instructions de src/rag/graph/knowledge_graph.cypher
     (généré par build_knowledge_graph.py)
  3. affiche le décompte final des nœuds et des relations

Usage :
    python src/rag/build_knowledge_graph.py
    python src/rag/load_knowledge_graph.py --reset
"""
import sys
import time
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from neo4j_query_api import run_query  # noqa: E402

CYPHER_PATH = Path(__file__).resolve().parent / "graph" / "knowledge_graph.cypher"


def read_statements(path: Path) -> list[str]:
    """Une instruction par ligne (format produit par build_knowledge_graph.py)."""
    statements = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("//"):
            continue
        statements.append(line.rstrip(";").strip())
    return statements


def run_with_retry(statement: str, retries: int = 3) -> None:
    for attempt in range(1, retries + 1):
        try:
            run_query(statement)
            return
        except requests.exceptions.HTTPError as e:
            # erreur Cypher (4xx) : inutile de réessayer
            if e.response is not None and e.response.status_code < 500:
                raise RuntimeError(f"{e.response.status_code} — {e.response.text}") from e
            if attempt == retries:
                raise
        except requests.exceptions.RequestException:
            if attempt == retries:
                raise
        time.sleep(2 * attempt)


def main() -> int:
    reset = "--reset" in sys.argv

    if not CYPHER_PATH.exists():
        print(f"[ERREUR] {CYPHER_PATH} introuvable — lancer d'abord build_knowledge_graph.py")
        return 1

    statements = read_statements(CYPHER_PATH)
    print(f"{len(statements)} instructions Cypher à exécuter")

    if reset:
        print("Vidage de la base (MATCH (n) DETACH DELETE n)...")
        run_with_retry("MATCH (n) DETACH DELETE n")

    start = time.time()
    for i, stmt in enumerate(statements, 1):
        try:
            run_with_retry(stmt)
        except Exception as e:
            print(f"\n[ERREUR] instruction {i}/{len(statements)} :\n  {stmt[:200]}\n  -> {e}")
            return 1
        if i % 50 == 0 or i == len(statements):
            print(f"  {i}/{len(statements)} instructions exécutées ({time.time() - start:.0f} s)")

    nodes = run_query("MATCH (n) RETURN labels(n)[0] AS type, count(*) AS n ORDER BY type")
    rels = run_query("MATCH ()-[r]->() RETURN type(r) AS type, count(*) AS n ORDER BY type")
    total_nodes = sum(v[1] for v in nodes["data"]["values"])
    total_rels = sum(v[1] for v in rels["data"]["values"])

    print("\n[OK] Graphe chargé")
    print(f"  Nœuds : {total_nodes}")
    for t, n in nodes["data"]["values"]:
        print(f"    - {t:<20} {n}")
    print(f"  Relations : {total_rels}")
    for t, n in rels["data"]["values"]:
        print(f"    - {t:<20} {n}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
