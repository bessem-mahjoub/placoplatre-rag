"""
Interface chatbot Streamlit pour le GraphRAG Placoplatre.
Appelle l'API FastAPI (src/api/main.py) qui doit deja tourner sur le port 8000.

Mise en forme des reponses :
- tableau  : les resultats de la requete sont toujours consultables dans
             "Voir les donnees" ; si la question demande un tableau, le LLM
             repond aussi en tableau ;
- graphique: si la question le demande, un graphique est trace a partir des
             VRAIS resultats de la requete (jamais de valeurs inventees) ;
- PDF      : si la question demande un rapport, un bouton de telechargement
             apparait sous la reponse ; la conversation entiere est aussi
             exportable depuis la barre laterale.

Lancement :
    streamlit run src/interface/app.py
"""
import os
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
from pdf_export import make_pdf  # noqa: E402

API_URL = os.getenv("GRAPHRAG_API_URL", "http://127.0.0.1:8000")

st.set_page_config(page_title="Placoplatre GraphRAG", page_icon="🏭")
st.title("🏭 Assistant Placoplatre")
st.caption(
    "Pose une question sur la production, la qualite ou la maintenance. "
    "La reponse est generee a partir du graphe de connaissances (Neo4j). "
    "Le chatbot garde le fil de la conversation (tu peux poser des questions "
    "de suivi comme \"lesquelles ?\"). Tu peux aussi demander un tableau, "
    "un graphique ou un rapport PDF."
)

if "messages" not in st.session_state:
    st.session_state.messages = []


def build_history(messages: list) -> list:
    """Reconstitue l'historique {question, reponse} a partir des messages affiches,
    pour l'envoyer a l'API et permettre les questions de suivi."""
    history = []
    i = 0
    while i < len(messages) - 1:
        if messages[i]["role"] == "user" and messages[i + 1]["role"] == "assistant":
            history.append(
                {"question": messages[i]["content"], "answer": messages[i + 1]["content"]}
            )
            i += 2
        else:
            i += 1
    return history


def qa_items(messages: list) -> list:
    """Paires question/reponse (+ donnees) pour l'export PDF."""
    items = []
    for i in range(len(messages) - 1):
        if messages[i]["role"] == "user" and messages[i + 1]["role"] == "assistant":
            items.append({
                "question": messages[i]["content"],
                "answer": messages[i + 1]["content"],
                "rows": messages[i + 1].get("rows") or [],
            })
    return items


def render_chart(chart: dict) -> None:
    df = pd.DataFrame(chart["data"])
    if df.empty:
        return
    if chart["type"] == "line":
        st.line_chart(df, x=chart["x"], y=chart["y"])
    else:
        st.bar_chart(df, x=chart["x"], y=chart["y"])
    st.caption("Graphique trace a partir des resultats de la requete sur le graphe.")


def render_extras(message: dict, index: int, question: str) -> None:
    """Affiche sous une reponse : graphique, donnees, bouton PDF, Cypher."""
    if message.get("chart"):
        render_chart(message["chart"])
    if message.get("retried"):
        st.caption("Requete Cypher auto-corrigee apres une premiere tentative echouee")
    if message.get("rows"):
        with st.expander(f"Voir les donnees ({len(message['rows'])} lignes)"):
            st.dataframe(pd.DataFrame(message["rows"]), use_container_width=True)
    if message.get("report"):
        pdf = make_pdf(
            "Rapport - Assistant Placoplatre",
            [{"question": question, "answer": message["content"], "rows": message.get("rows") or []}],
        )
        st.download_button(
            "📄 Telecharger ce rapport (PDF)",
            data=pdf,
            file_name=f"rapport_placoplatre_{datetime.now():%Y%m%d_%H%M}.pdf",
            mime="application/pdf",
            key=f"pdf_{index}",
        )
    if message.get("cypher"):
        with st.expander("Voir la requete Cypher generee"):
            st.code(message["cypher"], language="cypher")


# Barre laterale : export de toute la conversation
with st.sidebar:
    st.subheader("Export")
    items = qa_items(st.session_state.messages)
    if items:
        st.download_button(
            "📄 Exporter la conversation (PDF)",
            data=make_pdf("Conversation - Assistant Placoplatre", items),
            file_name=f"conversation_placoplatre_{datetime.now():%Y%m%d_%H%M}.pdf",
            mime="application/pdf",
        )
    else:
        st.caption("Pose une premiere question pour pouvoir exporter la conversation.")

# Affiche l'historique de la conversation
last_question = ""
for idx, message in enumerate(st.session_state.messages):
    with st.chat_message(message["role"]):
        st.markdown(message["content"])
        if message["role"] == "user":
            last_question = message["content"]
        else:
            render_extras(message, idx, last_question)

question = st.chat_input("Ex : Trace un graphique du cout de maintenance par machine")

if question:
    # Historique construit AVANT d'ajouter la question actuelle (uniquement les echanges precedents)
    history_for_request = build_history(st.session_state.messages)

    st.session_state.messages.append({"role": "user", "content": question})
    with st.chat_message("user"):
        st.markdown(question)

    with st.chat_message("assistant"):
        with st.spinner("Recherche dans le graphe et redaction de la reponse..."):
            try:
                resp = requests.post(
                    f"{API_URL}/chat",
                    json={"question": question, "history": history_for_request},
                    timeout=120,
                )
                resp.raise_for_status()
                data = resp.json()
                message = {
                    "role": "assistant",
                    "content": data["answer"],
                    "cypher": data.get("cypher", ""),
                    "retried": data.get("retried", False),
                    "rows": data.get("rows") or [],
                    "chart": data.get("chart"),
                    "report": data.get("report", False),
                }
            except requests.exceptions.RequestException as e:
                message = {
                    "role": "assistant",
                    "content": (
                        "Impossible de contacter l'API GraphRAG. "
                        f"Verifie qu'elle tourne bien sur {API_URL}.\n\nDetail : {e}"
                    ),
                }

        st.markdown(message["content"])
        render_extras(message, len(st.session_state.messages), question)

    st.session_state.messages.append(message)
    st.rerun()  # met a jour le bouton d'export de la barre laterale
