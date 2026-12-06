"""
Chaine LangChain qui orchestre tout le GraphRAG :
question (+ historique de conversation) -> Cypher (Claude) -> execution sur
Neo4j (avec auto-correction si la requete echoue) -> reponse redigee (Claude),
enrichie avec les KPI agreges de DuckDB Gold en complement du graphe.

Reutilise les prompts deja ecrits dans graph_retriever.py et answer_generator.py,
mais les fait passer par de vrais composants LangChain (ChatAnthropic + LCEL)
au lieu d'appeler l'API Anthropic a la main a plusieurs endroits differents.
"""
import os
import re
import sys
from pathlib import Path

from dotenv import load_dotenv
from langchain_anthropic import ChatAnthropic
from langchain_core.output_parsers import StrOutputParser
from langchain_core.prompts import ChatPromptTemplate
from langchain_core.runnables import RunnableLambda

ROOT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(ROOT_DIR / ".env")

sys.path.insert(0, str(Path(__file__).resolve().parent))
from neo4j_query_api import run_query  # noqa: E402
from graph_retriever import CYPHER_SYSTEM_PROMPT, format_context_for_prompt  # noqa: E402
from answer_generator import ANSWER_SYSTEM_PROMPT  # noqa: E402
from duckdb_context import get_kpi_context  # noqa: E402
from visuals import build_chart_spec, flatten_rows, wants_chart, wants_report, wants_table  # noqa: E402

ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY")
CLAUDE_MODEL = os.getenv("CLAUDE_MODEL", "claude-sonnet-4-5-20250929")

llm = ChatAnthropic(model=CLAUDE_MODEL, api_key=ANTHROPIC_API_KEY, max_tokens=500)
# Réponse finale : plus de marge que pour le Cypher. Avec le jeu de données
# élargi (ex. 20 tickets sur M1), 500 tokens coupaient la réponse en plein milieu.
answer_llm = ChatAnthropic(model=CLAUDE_MODEL, api_key=ANTHROPIC_API_KEY, max_tokens=1500)


def _clean_cypher(raw: str) -> str:
    cleaned = re.sub(r"^```(?:cypher)?", "", raw.strip()).strip()
    cleaned = re.sub(r"```$", "", cleaned).strip()
    return cleaned


def format_history(history: list) -> str:
    """
    Formate les derniers echanges de la conversation en texte, pour que le
    LLM puisse resoudre les questions de suivi ("lesquelles ?", "et pour L2 ?").
    `history` : liste de dicts {"question": str, "answer": str}, dans l'ordre
    chronologique. On ne garde que les 5 derniers echanges (assez pour le
    contexte, pas trop pour ne pas gonfler le prompt inutilement).
    """
    if not history:
        return ""
    turns = [h for h in history[-5:] if h.get("question") and h.get("answer")]
    if not turns:
        return ""
    formatted = "\n\n".join(f"Q: {t['question']}\nR: {t['answer']}" for t in turns)
    return (
        "Historique recent de la conversation (utilise-le UNIQUEMENT pour "
        "comprendre a quoi la question actuelle fait reference -- ex: "
        "\"lesquelles ?\", \"et pour L2 ?\", un pronom sans antecedent. "
        "Ce n'est JAMAIS une source de faits : tes reponses precedentes ne "
        "prouvent rien, seuls les resultats de la requete actuelle comptent) :\n"
        f"{formatted}\n\n"
    )


# --- Etape 1 : question (+ historique) -> Cypher ---
cypher_prompt = ChatPromptTemplate.from_messages(
    [("system", CYPHER_SYSTEM_PROMPT), ("user", "{history}Question actuelle : {question}")]
)
cypher_chain = cypher_prompt | llm | StrOutputParser() | RunnableLambda(_clean_cypher)

# --- Etape 1bis : correction d'un Cypher qui a echoue (1 seule tentative) ---
cypher_retry_prompt = ChatPromptTemplate.from_messages(
    [
        ("system", CYPHER_SYSTEM_PROMPT),
        ("user", "{question}"),
        ("assistant", "{failed_cypher}"),
        (
            "user",
            "Cette requete a echoue avec l'erreur suivante :\n{error}\n\n"
            "Corrige la requete Cypher pour qu'elle soit valide. Reponds "
            "UNIQUEMENT avec la nouvelle requete corrigee, sans explication.",
        ),
    ]
)
cypher_retry_chain = cypher_retry_prompt | llm | StrOutputParser() | RunnableLambda(_clean_cypher)


# --- Etape 2 : execution Neo4j, avec auto-correction si echec ---
def _execute_cypher(cypher: str) -> dict:
    """Execute une requete Cypher et renvoie {rows, error}."""
    try:
        result = run_query(cypher)
        fields = result["data"]["fields"]
        values = result["data"]["values"]
        rows = [dict(zip(fields, row)) for row in values]
        return {"rows": rows, "error": None}
    except Exception as e:  # noqa: BLE001
        return {"rows": [], "error": str(e)}


def execute_with_retry(question: str, cypher: str) -> dict:
    """
    Execute le Cypher. Si ca echoue, renvoie l'erreur a Claude pour qu'il
    corrige la requete, et reessaie UNE fois (pas de boucle infinie).
    """
    result = _execute_cypher(cypher)
    if result["error"] is None:
        return {"cypher": cypher, "rows": result["rows"], "error": None, "retried": False}

    original_cypher, original_error = cypher, result["error"]
    corrected_cypher = cypher_retry_chain.invoke(
        {"question": question, "failed_cypher": original_cypher, "error": original_error}
    )
    retry_result = _execute_cypher(corrected_cypher)
    return {
        "cypher": corrected_cypher,
        "rows": retry_result["rows"],
        "error": retry_result["error"],
        "retried": True,
        "original_cypher": original_cypher,
        "original_error": original_error,
    }


# --- Etape 3 : contexte (graphe + KPI DuckDB + historique) -> reponse redigee ---
answer_prompt = ChatPromptTemplate.from_messages(
    [
        ("system", ANSWER_SYSTEM_PROMPT),
        (
            "user",
            "{history}"
            "Question actuelle de l'utilisateur : {question}\n\n"
            "Contexte recupere dans le graphe (requete Cypher ciblee sur la question) :\n"
            "{graph_context}\n\n"
            "KPI agreges disponibles en complement (Gold DuckDB, toutes lignes/machines) :\n"
            "{kpi_context}\n\n"
            "Redige la reponse a la question actuelle, en te basant sur ces contextes. "
            "Utilise le graphe en priorite ; les KPI agreges servent de complement "
            "ou de secours si le graphe n'a pas suffi a repondre. Si l'historique "
            "montre que la question actuelle est une suite directe de la precedente, "
            "reponds de maniere naturelle et coherente avec la conversation.",
        ),
    ]
)
answer_chain = answer_prompt | answer_llm | StrOutputParser()


def answer_question(question: str, history: list | None = None) -> dict:
    """
    Point d'entree principal : execute toute la chaine GraphRAG pour une
    question, en tenant compte de l'historique recent de la conversation
    (liste de {"question": str, "answer": str}) pour resoudre les questions
    de suivi ("lesquelles ?", etc.).
    """
    history_text = format_history(history or [])

    cypher = cypher_chain.invoke({"question": question, "history": history_text})
    exec_result = execute_with_retry(question, cypher)

    # Si la requete ne renvoie rien alors qu'un historique etait fourni, il est
    # possible que l'historique ait "pollue" la requete (filtre herite d'une
    # question precedente). On retente une fois SANS historique, et on garde ce
    # second resultat seulement s'il trouve quelque chose.
    if not exec_result["rows"] and history_text:
        alt_cypher = cypher_chain.invoke({"question": question, "history": ""})
        alt_result = execute_with_retry(question, alt_cypher)
        if alt_result["rows"]:
            exec_result = alt_result

    graph_context = format_context_for_prompt(
        {
            "cypher": exec_result["cypher"],
            "rows": exec_result["rows"],
            "error": exec_result["error"],
        }
    )
    if exec_result.get("retried"):
        note = (
            f"(Note technique : la premiere requete generee a echoue "
            f"({exec_result['original_error']}) et a ete corrigee automatiquement "
            f"avant d'etre executee.)\n\n"
        )
        graph_context = note + graph_context

    # Mise en forme demandée (tableau / graphique / rapport PDF) : on prévient
    # le LLM de ce que l'interface affichera sous sa réponse, pour qu'il
    # n'écrive pas "je ne peux pas dessiner" et ne recopie pas les données.
    chart = build_chart_spec(exec_result["rows"], question) if wants_chart(question) else None
    report = wants_report(question)
    notes = []
    if wants_chart(question):
        notes.append(
            "Un graphique construit a partir de ces resultats sera affiche automatiquement "
            "sous ta reponse : commente-le en 2-3 phrases (valeur max, min, ecart notable)."
            if chart else
            "L'utilisateur demande un graphique, mais ces resultats ne contiennent pas de "
            "valeurs numeriques a tracer : dis-le simplement et propose une question qui "
            "permettrait d'en tracer un (ex. un total ou une moyenne par machine ou par ligne)."
        )
    if wants_table(question):
        notes.append("L'utilisateur demande un tableau : presente les resultats sous forme "
                     "de tableau markdown (colonnes claires, unites dans les en-tetes).")
    if report:
        notes.append("L'utilisateur demande un rapport : redige une reponse structuree "
                     "(titre, courtes sections, chiffres cles, conclusion). Un bouton de "
                     "telechargement PDF sera affiche automatiquement sous ta reponse : "
                     "ne dis pas que tu ne peux pas creer de PDF.")
    if notes:
        graph_context = "\n".join(f"(Consigne de mise en forme : {n})" for n in notes) + "\n\n" + graph_context

    kpi_context = get_kpi_context()
    answer = answer_chain.invoke(
        {
            "question": question,
            "history": history_text,
            "graph_context": graph_context,
            "kpi_context": kpi_context,
        }
    )
    return {
        "question": question,
        "cypher": exec_result["cypher"],
        "context": graph_context,
        "kpi_context": kpi_context,
        "answer": answer,
        "retried": exec_result.get("retried", False),
        "rows": flatten_rows(exec_result["rows"]),
        "chart": chart,
        "report": report,
    }


def main() -> int:
    question = sys.argv[1] if len(sys.argv) > 1 else "Quelle ligne a le plus de defauts qualite ?"
    result = answer_question(question)
    print(f"Question : {result['question']}\n")
    print("--- Contexte graphe ---")
    print(result["context"])
    print("\n--- Contexte KPI (DuckDB Gold) ---")
    print(result["kpi_context"])
    print("\n--- Reponse finale ---")
    print(result["answer"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
