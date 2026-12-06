"""
Détection des demandes de mise en forme (tableau, graphique, rapport PDF)
et préparation des données à afficher par l'interface.

Principe : le graphique et le tableau sont construits à partir des VRAIS
résultats de la requête Cypher, jamais à partir de valeurs écrites par le LLM.
Le LLM rédige le texte ; l'interface dessine les données.
"""
import json

CHART_KEYWORDS = (
    "graphique", "chart", "courbe", "diagramme", "histogramme", "camembert",
    "visualis", "plot", "dessine", "trace un", "trace le", "trace la", "trace les",
)
LINE_KEYWORDS = ("courbe", "evolution", "évolution", "tendance", "par mois", "dans le temps")
REPORT_KEYWORDS = ("pdf", "rapport")
TABLE_KEYWORDS = ("tableau", "table ")


def _wants(question: str, keywords: tuple) -> bool:
    q = question.lower()
    return any(k in q for k in keywords)


def wants_chart(question: str) -> bool:
    return _wants(question, CHART_KEYWORDS)


def wants_report(question: str) -> bool:
    return _wants(question, REPORT_KEYWORDS)


def wants_table(question: str) -> bool:
    return _wants(question, TABLE_KEYWORDS)


def _scalar(value):
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (list, tuple)):
        return ", ".join(str(v) for v in value)
    return json.dumps(value, ensure_ascii=False, default=str)


def flatten_rows(rows: list, max_rows: int = 200) -> list:
    """Aplatit les résultats Neo4j (nœuds renvoyés en entier -> une colonne par propriété)."""
    flat = []
    for row in rows[:max_rows]:
        out = {}
        for key, value in row.items():
            if isinstance(value, dict):
                props = value.get("properties", value)
                for k, v in props.items():
                    out[f"{key}.{k}" if len(row) > 1 else k] = _scalar(v)
            else:
                out[key] = _scalar(value)
        flat.append(out)
    return flat


def _is_number(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def build_chart_spec(rows: list, question: str) -> dict | None:
    """Renvoie {type, x, y, data} si les résultats se prêtent à un graphique, sinon None."""
    flat = flatten_rows(rows, max_rows=100)
    if not flat:
        return None
    columns = list(flat[0].keys())
    numeric = [c for c in columns
               if all(_is_number(r.get(c)) or r.get(c) is None for r in flat)
               and any(_is_number(r.get(c)) for r in flat)]
    labels = [c for c in columns if c not in numeric]
    if not numeric or not labels:
        return None
    chart_type = "line" if _wants(question, LINE_KEYWORDS) else "bar"
    data = [{labels[0]: str(r.get(labels[0])), **{c: r.get(c) for c in numeric[:3]}} for r in flat]
    if chart_type == "line":
        data.sort(key=lambda r: r[labels[0]])
    return {"type": chart_type, "x": labels[0], "y": numeric[:3], "data": data}
