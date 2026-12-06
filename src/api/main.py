"""
API FastAPI qui expose la chaine GraphRAG (src/rag/graph_rag_chain.py) via un
endpoint /chat, pour que l'interface (Streamlit) puisse l'appeler.

Lancement :
    uvicorn src.api.main:app --reload --port 8000

Documentation interactive une fois lance :
    http://localhost:8000/docs
"""
import sys
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "rag"))
from graph_rag_chain import answer_question  # noqa: E402

app = FastAPI(title="Placoplatre GraphRAG API")

# Autorise l'interface (Streamlit, autre port/origine) a appeler cette API
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


class HistoryTurn(BaseModel):
    question: str
    answer: str


class ChatRequest(BaseModel):
    question: str
    history: list[HistoryTurn] = []


class ChatResponse(BaseModel):
    question: str
    cypher: str
    context: str
    answer: str
    retried: bool = False
    rows: list[dict] = []          # résultats de la requête (tableau)
    chart: dict | None = None      # spécification du graphique, si demandé
    report: bool = False           # True si l'utilisateur a demandé un rapport / PDF


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.post("/chat", response_model=ChatResponse)
def chat(request: ChatRequest) -> dict:
    if not request.question.strip():
        raise HTTPException(status_code=400, detail="La question est vide.")
    try:
        history = [turn.model_dump() for turn in request.history]
        result = answer_question(request.question, history=history)
    except Exception as e:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=str(e)) from e
    return result
