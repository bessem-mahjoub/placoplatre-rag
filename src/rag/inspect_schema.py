"""
Petit script de diagnostic : affiche les vraies valeurs stockees dans le
graphe (saisons, proprietes des tickets de maintenance, etc.) pour verifier
qu'elles correspondent bien a ce qu'on decrit au LLM dans les prompts.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from neo4j_query_api import run_query  # noqa: E402


def show(title: str, cypher: str) -> None:
    print(f"\n=== {title} ===")
    print(f"Cypher : {cypher}")
    result = run_query(cypher)
    fields = result["data"]["fields"]
    for row in result["data"]["values"]:
        print(dict(zip(fields, row)))


def main() -> int:
    show("Valeurs distinctes de Saison.nom", "MATCH (s:Saison) RETURN DISTINCT s.nom AS valeur")
    show(
        "Proprietes d'un TicketMaintenance (exemple)",
        "MATCH (t:TicketMaintenance) RETURN t LIMIT 1",
    )
    show(
        "Proprietes d'un RapportProduction (exemple)",
        "MATCH (r:RapportProduction) RETURN r LIMIT 1",
    )
    show(
        "Proprietes d'une AlerteQualite (exemple)",
        "MATCH (a:AlerteQualite) RETURN a LIMIT 1",
    )
    show("Valeurs distinctes de TypeDefaut.nom", "MATCH (td:TypeDefaut) RETURN DISTINCT td.nom AS valeur")
    show("Valeurs distinctes de TypeProduit.nom", "MATCH (tp:TypeProduit) RETURN DISTINCT tp.nom AS valeur")
    return 0


if __name__ == "__main__":
    sys.exit(main())
