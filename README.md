# 🏭 Placoplatre RAG Platform

> **Final Year Project (PFE) — Data Engineering**
> Real-time industrial data platform with a GraphRAG chatbot for the plaster/construction industry.

---

## 📋 Project Overview

This project builds a **data engineering platform** that ingests, processes, and exposes industrial data through an AI-powered chatbot. It lets operators and engineers ask questions in natural language about production, quality alerts, and maintenance — instead of writing SQL/Cypher queries themselves.

> **Context:** Inspired by Placoplatre (Saint-Gobain) — Vaujours, France, the company hosting the author's work-study program.
> All data is AI-generated (synthetic). No internal company data is used.

---

## 🏗️ Architecture (as actually built)

```
Claude API (synthetic data generation)
        │
        ▼
   Kafka (streaming)  ──▶  Microsoft Fabric — Lakehouse Bronze
        │                          │  (PySpark notebook NB_001)
        │                          ▼
        │                   Lakehouse Silver (cleaned, validated)
        │                          │  (PySpark notebook NB_002)
        │                          ▼
        │                   Lakehouse Gold (aggregated KPIs)
        │
        ▼ orchestrated by
     Airflow (Docker) — DAG @daily:
     generate_data → kafka_producer → bronze_to_silver → silver_to_gold

  Silver layer ──▶ Neo4j AuraDB (Knowledge Graph: Line/Machine/Defect/Season)
  Gold layer   ──▶ DuckDB (local analytical layer, aggregated KPIs)

  Neo4j + DuckDB ──▶ GraphRAG (Cypher retriever + LangChain + Claude API)
                            │
                            ▼
                     FastAPI backend (/chat)
                            │
                            ▼
                     Streamlit chatbot UI
```

Everything (Kafka stack, Airflow, and the GraphRAG chatbot) runs in Docker via a single `docker-compose.yml`.

---

## 🛠️ Tech Stack (actually used)

| Layer | Technology | Role |
|---|---|---|
| Data generation | **Claude API** | Generates synthetic production/quality/maintenance/IoT data |
| Streaming | **Apache Kafka** (+ Zookeeper, Schema Registry) | Ingests generated events |
| Data platform | **Microsoft Fabric** (Lakehouses, OneLake, PySpark notebooks) | Bronze → Silver → Gold medallion architecture |
| Orchestration | **Apache Airflow** (Docker) | Runs the 4-step pipeline daily |
| Analytics | **DuckDB** | Local SQL layer on top of the Gold KPI tables |
| Knowledge Graph | **Neo4j AuraDB** (Free tier) | Stores entities/relations (Line, Machine, Defect, Season, ...) |
| GraphRAG orchestration | **LangChain** | Chains: question → Cypher → retrieval → answer |
| LLM | **Claude API** | Generates Cypher queries, corrects invalid ones, writes final answers |
| Backend | **FastAPI** | Exposes the GraphRAG chain as a `/chat` endpoint |
| Frontend | **Streamlit** | Chat interface with conversation memory |
| Data quality | **Data Contracts (YAML)** + custom validator | Validates generated data against a business schema |
| Deployment | **Docker Compose** | Runs the full stack (data pipeline + chatbot) locally |

Two things planned early on were deliberately **not** implemented, to keep the 4-week scope realistic: a vector index (Azure AI Search) — not needed, the data volume is small enough that direct Cypher + aggregated KPIs are sufficient — and observability tooling (OpenTelemetry/Grafana/Monte Carlo), dropped to prioritize the GraphRAG core.

### A notable engineering detail

Neo4j's official Python driver (Bolt protocol, port 7687) is blocked in the development environment (most likely intercepted by local antivirus software). Rather than depending on it, all Python↔Neo4j communication goes through **Neo4j Aura's HTTPS Query API** instead (`src/rag/neo4j_query_api.py`) — a clean workaround that turned out to be simpler and just as capable (parameterized Cypher, JSON responses) as the Bolt driver would have been.

---

## 📁 Project Structure

```
placoplatre-rag/
├── docker-compose.yml          # full stack: Kafka, Airflow, GraphRAG API + UI
├── docker/
│   ├── Dockerfile.airflow
│   └── Dockerfile.graphrag     # shared image for the FastAPI + Streamlit services
├── .env.example                 # environment variables template (copy to .env)
│
├── contracts/                   # Data Contracts (YAML) + README
├── src/
│   ├── ingestion/                # data_generator.py, kafka_producer.py
│   ├── processing/               # medallion_pipeline.py
│   ├── validation/               # contract_validator.py
│   ├── analytics/                # exports Fabric Gold/Silver -> local Parquet/DuckDB
│   ├── rag/                      # the GraphRAG pipeline
│   │   ├── neo4j_query_api.py        # HTTP client for Neo4j (bypasses the blocked Bolt driver)
│   │   ├── build_knowledge_graph.py  # generates the graph-loading Cypher script
│   │   ├── graph/knowledge_graph.cypher
│   │   ├── graph_retriever.py        # question -> Cypher -> raw result
│   │   ├── answer_generator.py       # raw result -> written answer
│   │   ├── graph_rag_chain.py        # full LangChain orchestration (+ retry + KPI + memory)
│   │   ├── duckdb_context.py         # Gold KPIs as complementary context
│   │   ├── inspect_schema.py         # diagnostic: real Neo4j property/value names
│   │   └── test_neo4j_connection.py  # Bolt driver test (kept for reference, not used at runtime)
│   ├── api/                      # FastAPI backend (main.py, /chat endpoint)
│   └── interface/                 # Streamlit chatbot UI
│
├── airflow/dags/                 # Airflow DAG (placoplatre_pipeline.py)
└── data/, duckdb/                 # generated/derived data (gitignored)
```

---

## 🚀 Quick Start

### Prerequisites
- Docker Desktop
- A Microsoft Fabric workspace (for the data pipeline) — optional if you only want to run the chatbot against an already-loaded Neo4j graph
- API keys: Anthropic (Claude), Neo4j AuraDB, Microsoft Fabric

### 1. Clone and configure
```bash
git clone https://github.com/bessem-mahjoub/placoplatre-rag.git
cd placoplatre-rag
cp .env.example .env
# edit .env with your real API keys / IDs
```

### 2. Start everything with Docker
```bash
docker compose up -d
docker compose ps   # all services should be "Up"
```

This starts: Kafka stack + Airflow (data pipeline, http://localhost:8085) **and** the GraphRAG chatbot (FastAPI on :8000, Streamlit on :8501).

### 3. Run the data pipeline (optional, needs Fabric access)
Open http://localhost:8085 (login `admin`/`admin`), enable the `placoplatre_pipeline` DAG, and trigger it. See `contracts/README.md` and the project journal for the full Fabric setup.

### 4. Use the chatbot
Open **http://localhost:8501** and ask a question.

---

## 💬 Example Chatbot Queries (tested)

```
"Quelle ligne a le plus de defauts qualite ?"
"Quel est le cout total des tickets de maintenance ?"
"Quel est le taux de defaut moyen par ligne ?"
"Compare les performances de la ligne L1 et de la ligne L2"
"Combien d'alertes qualite sont critiques ?"
"lesquelles ?"   ← follow-up question, the chatbot keeps conversation context
```

The chatbot also correctly declines to answer questions unrelated to the plant's data (e.g. general knowledge questions) instead of making up an answer.

---

## 👤 Author

**Bassem Mahjoub**
Data Engineering — PFE 2026
Placoplatre (Saint-Gobain) — Vaujours, France

---

## 📄 License

This project is for academic purposes only.
All data used is AI-generated. No proprietary Placoplatre data is included.
