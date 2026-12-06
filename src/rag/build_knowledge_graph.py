"""
Construit le Knowledge Graph (S2) à partir des données Silver locales
(exportées par src/analytics/export_silver_to_local.py) et génère un
script Cypher prêt à coller dans Neo4j Aura Query Studio.

Pourquoi un fichier .cypher plutôt qu'un chargement direct via le driver
Python : la connexion Neo4j locale est bloquée par l'antivirus de ce PC
(cf. journal S1). Le navigateur, lui, se connecte sans problème -> on
génère le script, on le colle dans Aura Query Studio.

Usage :
    python src/rag/build_knowledge_graph.py

Sortie :
    src/rag/graph/knowledge_graph.cypher
"""
import sys
from pathlib import Path

import pandas as pd

ROOT_DIR = Path(__file__).resolve().parents[2]
DATA_SILVER_DIR = ROOT_DIR / "data" / "silver"
OUTPUT_PATH = Path(__file__).resolve().parent / "graph" / "knowledge_graph.cypher"

SEASON_BY_MONTH = {
    12: "Hiver", 1: "Hiver", 2: "Hiver",
    3: "Printemps", 4: "Printemps", 5: "Printemps",
    6: "Ete", 7: "Ete", 8: "Ete",
    9: "Automne", 10: "Automne", 11: "Automne",
}


def esc(value) -> str:
    """Échappe une valeur pour un littéral Cypher entre guillemets doubles."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return "null"
    # Liste (ex. parts_replaced) -> litteral de liste Cypher. Neo4j accepte
    # nativement une propriete de type liste de chaines.
    if isinstance(value, (list, tuple, set)):
        return "[" + ", ".join(esc(v) for v in value) + "]"
    if hasattr(value, "tolist") and getattr(value, "ndim", 0) == 1:
        return "[" + ", ".join(esc(v) for v in value.tolist()) + "]"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    s = str(value).replace("\\", "\\\\").replace('"', '\\"')
    return f'"{s}"'


def season_of(ts) -> str:
    return SEASON_BY_MONTH[pd.Timestamp(ts).month]


def main() -> int:
    production = pd.read_parquet(DATA_SILVER_DIR / "silver_production.parquet")
    alerts = pd.read_parquet(DATA_SILVER_DIR / "silver_alerts.parquet")
    tickets = pd.read_parquet(DATA_SILVER_DIR / "silver_tickets.parquet")

    for df in (production, alerts, tickets):
        df["timestamp"] = pd.to_datetime(df["timestamp"])
        df["saison"] = df["timestamp"].apply(season_of)

    lines = set(production["line_id"]) | set(alerts["line_id"]) | set(tickets["line_id"])
    products = set(production["product_type"]) | set(alerts["product_type"])
    defect_types = set(alerts["alert_type"]) | set(tickets["incident_type"])
    seasons = {"Hiver", "Printemps", "Ete", "Automne"}

    # Machine <-> Ligne : PAS une relation 1-à-1 dans ces données. Une même
    # machine (ex. M1) intervient sur plusieurs lignes selon les tickets
    # (constaté en inspectant silver_tickets). On garde donc TOUTES les
    # paires observées (many-to-many), pas juste la dernière vue.
    machine_line_pairs = sorted(
        set(map(tuple, tickets[["machine_id", "line_id"]].drop_duplicates().values.tolist()))
    )
    machines = sorted({m for m, _ in machine_line_pairs})

    lines_out = []

    lines_out.append("// ===== Contraintes d'unicité =====")
    for label, key in [
        ("Ligne", "id"), ("Machine", "id"), ("TypeProduit", "nom"),
        ("TypeDefaut", "nom"), ("Saison", "nom"),
        ("RapportProduction", "id"), ("AlerteQualite", "id"), ("TicketMaintenance", "id"),
    ]:
        lines_out.append(
            f"CREATE CONSTRAINT IF NOT EXISTS FOR (n:{label}) REQUIRE n.{key} IS UNIQUE;"
        )

    lines_out.append("\n// ===== Nœuds de référence =====")
    for line_id in sorted(lines):
        lines_out.append(f'MERGE (:Ligne {{id: {esc(line_id)}}});')
    for machine_id in machines:
        lines_out.append(f'MERGE (:Machine {{id: {esc(machine_id)}}});')
    for product in sorted(products):
        lines_out.append(f'MERGE (:TypeProduit {{nom: {esc(product)}}});')
    for defect in sorted(defect_types):
        lines_out.append(f'MERGE (:TypeDefaut {{nom: {esc(defect)}}});')
    for season in sorted(seasons):
        lines_out.append(f'MERGE (:Saison {{nom: {esc(season)}}});')

    lines_out.append("\n// ===== Relation Machine <-> Ligne (many-to-many observé) =====")
    for machine_id, line_id in machine_line_pairs:
        lines_out.append(
            f"MATCH (m:Machine {{id: {esc(machine_id)}}}), (l:Ligne {{id: {esc(line_id)}}}) "
            f"MERGE (m)-[:INTERVIENT_SUR]->(l);"
        )

    lines_out.append("\n// ===== RapportProduction =====")
    for _, r in production.iterrows():
        props = {
            "id": r["report_id"], "timestamp": r["timestamp"].isoformat(),
            "boards_produced": int(r["boards_produced"]), "boards_rejected": int(r["boards_rejected"]),
            "defect_rate": float(r["defect_rate"]), "shift": r["shift"],
            "quality_status": r["quality_status"], "operator_id": r["operator_id"],
        }
        prop_str = ", ".join(f"{k}: {esc(v)}" for k, v in props.items())
        lines_out.append(f"MERGE (rp:RapportProduction {{id: {esc(r['report_id'])}}}) SET rp += {{{prop_str}}};")
        lines_out.append(
            f"MATCH (rp:RapportProduction {{id: {esc(r['report_id'])}}}), (l:Ligne {{id: {esc(r['line_id'])}}}) "
            f"MERGE (l)-[:A_PRODUIT]->(rp);"
        )
        lines_out.append(
            f"MATCH (rp:RapportProduction {{id: {esc(r['report_id'])}}}), (tp:TypeProduit {{nom: {esc(r['product_type'])}}}) "
            f"MERGE (rp)-[:CONCERNE]->(tp);"
        )
        lines_out.append(
            f"MATCH (rp:RapportProduction {{id: {esc(r['report_id'])}}}), (s:Saison {{nom: {esc(r['saison'])}}}) "
            f"MERGE (rp)-[:SURVENU_PENDANT]->(s);"
        )

    lines_out.append("\n// ===== AlerteQualite =====")
    for _, r in alerts.iterrows():
        props = {
            "id": r["alert_id"], "timestamp": r["timestamp"].isoformat(),
            "severity": r["severity"], "measured_value": float(r["measured_value"]),
            "threshold_value": float(r["threshold_value"]), "unit": r["unit"],
            "resolved": bool(r["resolved"]), "is_critical": bool(r["is_critical"]),
            "resolution_time_minutes": (
                float(r["resolution_time_minutes"]) if pd.notna(r["resolution_time_minutes"]) else None
            ),
        }
        prop_str = ", ".join(f"{k}: {esc(v)}" for k, v in props.items())
        lines_out.append(f"MERGE (aq:AlerteQualite {{id: {esc(r['alert_id'])}}}) SET aq += {{{prop_str}}};")
        lines_out.append(
            f"MATCH (aq:AlerteQualite {{id: {esc(r['alert_id'])}}}), (l:Ligne {{id: {esc(r['line_id'])}}}) "
            f"MERGE (l)-[:A_SIGNALE]->(aq);"
        )
        lines_out.append(
            f"MATCH (aq:AlerteQualite {{id: {esc(r['alert_id'])}}}), (td:TypeDefaut {{nom: {esc(r['alert_type'])}}}) "
            f"MERGE (aq)-[:EST_DE_TYPE]->(td);"
        )
        lines_out.append(
            f"MATCH (aq:AlerteQualite {{id: {esc(r['alert_id'])}}}), (tp:TypeProduit {{nom: {esc(r['product_type'])}}}) "
            f"MERGE (aq)-[:CONCERNE]->(tp);"
        )
        lines_out.append(
            f"MATCH (aq:AlerteQualite {{id: {esc(r['alert_id'])}}}), (s:Saison {{nom: {esc(r['saison'])}}}) "
            f"MERGE (aq)-[:SURVENU_PENDANT]->(s);"
        )

    lines_out.append("\n// ===== TicketMaintenance =====")
    for _, r in tickets.iterrows():
        props = {
            "id": r["ticket_id"], "timestamp": r["timestamp"].isoformat(),
            "priority": r["priority"], "status": r["status"],
            "downtime_hours": float(r["downtime_hours"]), "cost_euros": float(r["cost_euros"]),
            "is_emergency": bool(r["is_emergency"]), "technician_id": r["technician_id"],
            # Connaissance de reparation : ce qui a cause la panne, ce qui a ete
            # fait pour la resoudre, et les pieces remplacees. C'est ce qui
            # permet au chatbot de repondre "comment a-t-on repare ce type de
            # panne la derniere fois" au lieu de seulement la compter.
            "root_cause": r["root_cause"], "action_taken": r["action_taken"],
            "parts_replaced": r["parts_replaced"],
        }
        prop_str = ", ".join(f"{k}: {esc(v)}" for k, v in props.items())
        lines_out.append(f"MERGE (tm:TicketMaintenance {{id: {esc(r['ticket_id'])}}}) SET tm += {{{prop_str}}};")
        lines_out.append(
            f"MATCH (tm:TicketMaintenance {{id: {esc(r['ticket_id'])}}}), (m:Machine {{id: {esc(r['machine_id'])}}}) "
            f"MERGE (m)-[:A_EU]->(tm);"
        )
        lines_out.append(
            f"MATCH (tm:TicketMaintenance {{id: {esc(r['ticket_id'])}}}), (l:Ligne {{id: {esc(r['line_id'])}}}) "
            f"MERGE (tm)-[:SUR_LIGNE]->(l);"
        )
        lines_out.append(
            f"MATCH (tm:TicketMaintenance {{id: {esc(r['ticket_id'])}}}), (td:TypeDefaut {{nom: {esc(r['incident_type'])}}}) "
            f"MERGE (tm)-[:EST_DE_TYPE]->(td);"
        )
        lines_out.append(
            f"MATCH (tm:TicketMaintenance {{id: {esc(r['ticket_id'])}}}), (s:Saison {{nom: {esc(r['saison'])}}}) "
            f"MERGE (tm)-[:SURVENU_PENDANT]->(s);"
        )

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_PATH.write_text("\n".join(lines_out) + "\n", encoding="utf-8")

    print(f"[OK] Script Cypher généré : {OUTPUT_PATH.relative_to(ROOT_DIR)}")
    print(f"  - {len(lines)} lignes de production, {len(machines)} machines, {len(machine_line_pairs)} paires machine-ligne")
    print(f"  - {len(products)} types de produit, {len(defect_types)} types de défaut, {len(seasons)} saisons")
    print(f"  - {len(production)} RapportProduction, {len(alerts)} AlerteQualite, {len(tickets)} TicketMaintenance")
    print(f"  - {len(lines_out)} instructions Cypher au total")
    return 0


if __name__ == "__main__":
    sys.exit(main())
