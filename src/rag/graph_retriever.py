"""
Retriever GraphRAG : transforme une question en langage naturel en requete
Cypher, l'execute sur Neo4j (via la Query API HTTP), et formate le resultat
en contexte textuel exploitable par le LLM pour generer une reponse finale.
"""
import json
import os
import re
import sys
from pathlib import Path

from anthropic import Anthropic
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(ROOT_DIR / ".env")

sys.path.insert(0, str(Path(__file__).resolve().parent))
from neo4j_query_api import run_query  # noqa: E402

ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY")
CLAUDE_MODEL = os.getenv("CLAUDE_MODEL", "claude-sonnet-4-5-20250929")

_client = Anthropic(api_key=ANTHROPIC_API_KEY)

# --- Schema du graphe (verifie contre les vraies donnees le 03/09 via
# inspect_schema.py -- ne pas deviner les noms de proprietes, toujours
# verifier avec ce script si le schema change) ---
GRAPH_SCHEMA = """
Noeuds et proprietes (noms exacts, verifies dans la base) :

- Ligne(id)
- Machine(id)

- TypeProduit(nom)
  valeurs possibles : AquaBoard, BA13, BA18, BA25, FireStop

- TypeDefaut(nom)
  valeurs pour les AlerteQualite : surface_defect, thickness_deviation, humidity_excess, hardening_issue, weight_anomaly
  valeurs pour les TicketMaintenance : breakdown, corrective, emergency, preventive

- Saison(nom)
  valeurs EXACTES (avec majuscule initiale) : Hiver, Printemps, Ete, Automne
  (attention : "Ete" sans accent, pas "Été")

- RapportProduction(id, timestamp, shift, operator_id, boards_produced,
  boards_rejected, defect_rate, quality_status)

- AlerteQualite(id, timestamp, severity, measured_value, threshold_value,
  unit, is_critical, resolved, resolution_time_minutes)

- TicketMaintenance(id, timestamp, technician_id, priority, status,
  is_emergency, cost_euros, downtime_hours,
  root_cause, action_taken, parts_replaced)
  root_cause     : texte libre decrivant la cause reelle de la panne
  action_taken   : texte libre decrivant la reparation effectuee
  parts_replaced : liste de chaines (pieces remplacees), peut etre vide

Relations :
- (Ligne)-[:A_PRODUIT]->(RapportProduction)
- (RapportProduction)-[:CONCERNE]->(TypeProduit)
- (Ligne)-[:A_SIGNALE]->(AlerteQualite)
- (AlerteQualite)-[:EST_DE_TYPE]->(TypeDefaut)
- (Machine)-[:A_EU]->(TicketMaintenance)
- (TicketMaintenance)-[:EST_DE_TYPE]->(TypeDefaut)
- (TicketMaintenance)-[:SUR_LIGNE]->(Ligne)
- (Machine)-[:INTERVIENT_SUR]->(Ligne)
- (RapportProduction)-[:SURVENU_PENDANT]->(Saison)
- (AlerteQualite)-[:SURVENU_PENDANT]->(Saison)
- (TicketMaintenance)-[:SURVENU_PENDANT]->(Saison)
"""

CYPHER_SYSTEM_PROMPT = f"""Tu es un expert Neo4j/Cypher. Voici le schema du graphe :
{GRAPH_SCHEMA}

Regles :
- Reponds UNIQUEMENT avec la requete Cypher, sans explication, sans balises markdown.
- Utilise toujours une clause LIMIT raisonnable (25 maximum) sauf pour les agregations (count, avg, sum...).
- N'utilise QUE les labels, relations et noms de proprietes exacts du schema ci-dessus.
  Ne devine jamais un nom de propriete qui n'y figure pas.
- Pour comparer une propriete de type texte a une valeur donnee par l'utilisateur
  (nom de saison, type de defaut, statut...), compare toujours en minuscules des deux
  cotes avec toLower() (ex: toLower(s.nom) = toLower("hiver")) plutot qu'une egalite
  stricte, au cas ou la casse ne correspondrait pas exactement.
- Quand la question porte sur la CAUSE d'une panne ou sur la MANIERE de la
  reparer, retourne les proprietes root_cause, action_taken et parts_replaced
  des TicketMaintenance concernes, et non un simple comptage. Filtre sur la
  machine, la ligne ou le type d'incident mentionne dans la question.
- Pour chercher un mot dans un texte libre (root_cause, action_taken), utilise
  toLower(t.root_cause) CONTAINS toLower("<mot>") plutot qu'une egalite.
- Pour chercher une piece dans parts_replaced, utilise
  any(p IN t.parts_replaced WHERE toLower(p) CONTAINS toLower("<mot>")).
- Si la question demande un graphique, une courbe ou une visualisation, renvoie une
  AGREGATION exploitable pour un graphique : une colonne de libelle (machine, ligne,
  type, mois...) puis une ou plusieurs colonnes NUMERIQUES avec des alias explicites
  (ex. RETURN m.id AS machine, sum(t.cost_euros) AS cout_total), triee par libelle
  ou par valeur. Pour une evolution dans le temps, utilise le mois :
  substring(x.timestamp, 0, 7) AS mois, trie par mois.
"""


def question_to_cypher(question: str) -> str:
    """Demande a Claude de traduire une question en langage naturel en Cypher."""
    resp = _client.messages.create(
        model=CLAUDE_MODEL,
        max_tokens=400,
        system=CYPHER_SYSTEM_PROMPT,
        messages=[{"role": "user", "content": question}],
    )
    cypher = resp.content[0].text.strip()
    # Nettoyage au cas ou le modele ajoute quand meme des balises ```cypher
    cypher = re.sub(r"^```(?:cypher)?", "", cypher).strip()
    cypher = re.sub(r"```$", "", cypher).strip()
    return cypher


def retrieve_graph_context(question: str) -> dict:
    """Genere le Cypher, l'execute, et renvoie {cypher, rows, error}."""
    cypher = question_to_cypher(question)
    try:
        result = run_query(cypher)
        fields = result["data"]["fields"]
        values = result["data"]["values"]
        rows = [dict(zip(fields, row)) for row in values]
        return {"cypher": cypher, "rows": rows, "error": None}
    except Exception as e:  # noqa: BLE001
        return {"cypher": cypher, "rows": [], "error": str(e)}


def format_context_for_prompt(context: dict) -> str:
    """Transforme le resultat en texte lisible pour l'injecter dans le prompt final."""
    if context["error"]:
        return (
            f"(La requete Cypher generee a echoue : {context['error']}\n"
            f"Cypher tente : {context['cypher']})"
        )
    if not context["rows"]:
        return f"(Aucun resultat trouve dans le graphe pour cette question.\nCypher : {context['cypher']})"
    return (
        f"Requete Cypher executee :\n{context['cypher']}\n\n"
        f"Resultats ({len(context['rows'])} lignes) :\n"
        + json.dumps(context["rows"], ensure_ascii=False, indent=2, default=str)
    )


def main() -> int:
    question = sys.argv[1] if len(sys.argv) > 1 else "Quelle ligne a le plus de defauts qualite ?"
    print(f"Question : {question}\n")
    context = retrieve_graph_context(question)
    print(format_context_for_prompt(context))
    return 0


if __name__ == "__main__":
    sys.exit(main())
