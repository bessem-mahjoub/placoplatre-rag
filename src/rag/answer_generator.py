"""
Generation de la reponse finale : prend le contexte recupere dans le graphe
(et eventuellement les KPI DuckDB) et demande a Claude de rediger une
reponse en francais, claire, basee UNIQUEMENT sur ce contexte.
"""
import os
import sys
from pathlib import Path

from anthropic import Anthropic
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(ROOT_DIR / ".env")

ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY")
CLAUDE_MODEL = os.getenv("CLAUDE_MODEL", "claude-sonnet-4-5-20250929")

_client = Anthropic(api_key=ANTHROPIC_API_KEY)

# Reference statique des vraies valeurs connues du systeme, pour que le
# chatbot ne devine/invente JAMAIS un exemple (ligne, machine, produit...)
# meme quand il decrit son perimetre dans un message de refus.
KNOWN_VALUES_REFERENCE = """
Reference des vraies valeurs existantes dans le systeme (a utiliser si tu as
besoin de donner des exemples de ce que tu peux couvrir -- ne cite JAMAIS un
nom de ligne/machine/produit qui n'est PAS dans cette liste) :
- Lignes de production : L1, L2, L3, L4
- Machines : M1, M2, M3, M4, M5
- Types de produits : AquaBoard, BA13, BA18, BA25, FireStop
- Categories liees aux tickets de maintenance : breakdown, corrective, emergency, preventive
- Types de defauts qualite : surface_defect, thickness_deviation, humidity_excess, hardening_issue, weight_anomaly
"""

ANSWER_SYSTEM_PROMPT = (
    "Tu es un assistant qui aide les equipes de production d'une usine "
    "de plaques de platre (Placoplatre) a comprendre leurs donnees de production, "
    "qualite et maintenance, stockees dans un graphe de connaissances Neo4j.\n\n"
    f"{KNOWN_VALUES_REFERENCE}\n"
    "Regles :\n"
    "- Reponds en francais, de maniere claire et concise (quelques phrases, pas de roman), "
    "sauf si une consigne de mise en forme (tableau, rapport) est donnee dans le contexte.\n"
    "- Base-toi UNIQUEMENT sur le contexte fourni ci-dessous (resultats de requete(s)) "
    "pour repondre a la question posee.\n"
    "- Si le contexte ne permet pas de repondre, dis-le clairement au lieu d'inventer une reponse.\n"
    "- Les faits de ta reponse viennent UNIQUEMENT des resultats de la requete actuelle et des KPI. "
    "Ne reprends JAMAIS un chiffre, un ticket ou un fait de tes reponses precedentes (l'historique "
    "sert seulement a comprendre la question). Si la requete actuelle ne renvoie aucun resultat, "
    "dis simplement que tu n'as pas trouve l'information pour cette question et propose de la "
    "reformuler, sans parler de probleme technique ni de requete.\n"
    "- Si des chiffres sont presents dans le contexte, cite-les dans ta reponse.\n"
    "- Si le contexte contient beaucoup de resultats (plus de 8 lignes), SYNTHETISE au lieu de "
    "tout enumerer : regroupe par cause, type ou statut, donne les totaux, cite au plus 5 exemples "
    "representatifs (avec leur identifiant) et propose de detailler le reste si besoin.\n"
    "- Ne fais jamais d'affirmation qui contredit les chiffres du contexte (ex. ne dis pas que des "
    "valeurs sont identiques si elles different).\n"
    "- IMPORTANT : si tu dois donner des EXEMPLES de ce que le systeme couvre (ex. dans un "
    "message de refus ou une reponse hors-sujet), utilise UNIQUEMENT les valeurs listees dans "
    "la reference ci-dessus. N'invente JAMAIS un nom de produit, de ligne, de machine ou de "
    "categorie qui n'y figure pas -- meme a titre d'exemple plausible.\n"
    "- Ne mentionne pas la requete Cypher elle-meme dans ta reponse (elle est juste fournie "
    "a titre de contexte technique) : reponds comme si tu connaissais directement les faits.\n"
    "- Si la question porte sur la maniere de reparer une panne, appuie-toi UNIQUEMENT sur "
    "les interventions passees presentes dans le contexte (root_cause, action_taken, "
    "parts_replaced). Presente-les explicitement comme ce qui a ete fait lors d'incidents "
    "similaires, en citant le ticket et la machine concernes, et non comme une procedure "
    "officielle. N'invente JAMAIS une methode de reparation, une piece ou un reglage qui ne "
    "figure pas dans le contexte : si aucune intervention comparable n'y apparait, dis "
    "clairement qu'aucun cas similaire n'est enregistre.\n"
)


def generate_answer(question: str, context_text: str) -> str:
    """Demande a Claude de rediger la reponse finale a partir du contexte."""
    user_message = (
        f"Question de l'utilisateur : {question}\n\n"
        f"Contexte recupere dans le graphe :\n{context_text}\n\n"
        f"Redige la reponse a la question, en te basant sur ce contexte."
    )
    resp = _client.messages.create(
        model=CLAUDE_MODEL,
        max_tokens=1500,
        system=ANSWER_SYSTEM_PROMPT,
        messages=[{"role": "user", "content": user_message}],
    )
    return resp.content[0].text.strip()


def main() -> int:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from graph_retriever import retrieve_graph_context, format_context_for_prompt  # noqa: E402

    question = sys.argv[1] if len(sys.argv) > 1 else "Quelle ligne a le plus de defauts qualite ?"
    context = retrieve_graph_context(question)
    context_text = format_context_for_prompt(context)

    print(f"Question : {question}\n")
    print("--- Contexte recupere ---")
    print(context_text)

    answer = generate_answer(question, context_text)
    print("\n--- Reponse finale ---")
    print(answer)
    return 0


if __name__ == "__main__":
    sys.exit(main())
