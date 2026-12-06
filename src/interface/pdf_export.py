"""
Génération de rapports PDF à partir des réponses du chatbot (fpdf2).

Les polices intégrées de fpdf2 ne couvrent que le latin-1 : les caractères
hors de cet alphabet (€, guillemets typographiques, flèches, emojis) sont
remplacés par un équivalent lisible avant l'écriture.
"""
import re
from datetime import datetime

from fpdf import FPDF

REPLACEMENTS = {
    "€": "EUR", "’": "'", "‘": "'", "“": '"', "”": '"', "–": "-", "—": "-",
    "…": "...", "•": "-", "→": "->", "←": "<-", "≥": ">=", "≤": "<=", "×": "x",
    " ": " ", " ": " ",
}


def _latin1(text: str) -> str:
    for k, v in REPLACEMENTS.items():
        text = text.replace(k, v)
    return text.encode("latin-1", "ignore").decode("latin-1")


def _clean_inline(text: str) -> str:
    text = re.sub(r"\*\*(.+?)\*\*", r"\1", text)
    text = re.sub(r"`(.+?)`", r"\1", text)
    return _latin1(text)


class _Report(FPDF):
    def header(self):
        self.set_font("Helvetica", "B", 9)
        self.set_text_color(120, 120, 120)
        self.cell(0, 6, "Assistant Placoplatre - GraphRAG", new_x="LMARGIN", new_y="NEXT", align="R")
        self.set_text_color(0, 0, 0)

    def footer(self):
        self.set_y(-12)
        self.set_font("Helvetica", "", 8)
        self.set_text_color(120, 120, 120)
        self.cell(0, 6, f"Page {self.page_no()}", align="C")


def _write_markdown(pdf: FPDF, text: str) -> None:
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            pdf.ln(2)
            continue
        if line.startswith("|"):
            if set(line.replace("|", "").strip()) <= set("-: "):
                continue  # ligne de séparation d'un tableau markdown
            cells = [c.strip() for c in line.strip("|").split("|")]
            pdf.set_font("Courier", "", 8)
            pdf.multi_cell(0, 4.5, _clean_inline(" | ".join(cells)), new_x="LMARGIN", new_y="NEXT")
            continue
        if line.startswith("#"):
            pdf.set_font("Helvetica", "B", 12)
            pdf.multi_cell(0, 7, _clean_inline(line.lstrip("#").strip()), new_x="LMARGIN", new_y="NEXT")
            continue
        if line[:2] in ("- ", "* ") or re.match(r"^\d+\.\s", line):
            line = "- " + re.sub(r"^([-*]|\d+\.)\s+", "", line)
            pdf.set_x(pdf.l_margin + 4)
        pdf.set_font("Helvetica", "", 10)
        pdf.multi_cell(0, 5.5, _clean_inline(line), new_x="LMARGIN", new_y="NEXT")


def _write_table(pdf: FPDF, rows: list, max_rows: int = 40, max_cols: int = 6) -> None:
    if not rows:
        return
    cols = list(rows[0].keys())[:max_cols]
    pdf.ln(2)
    pdf.set_font("Helvetica", "B", 9)
    pdf.cell(0, 6, f"Donnees issues du graphe ({len(rows)} lignes)", new_x="LMARGIN", new_y="NEXT")
    pdf.set_font("Helvetica", "", 7)
    try:
        with pdf.table(text_align="LEFT", line_height=4) as table:
            header = table.row()
            for c in cols:
                header.cell(_latin1(str(c)))
            for r in rows[:max_rows]:
                row = table.row()
                for c in cols:
                    value = "" if r.get(c) is None else str(r.get(c))
                    row.cell(_latin1(value[:80]))
    except Exception:  # noqa: BLE001 — repli texte si la table ne tient pas
        for r in rows[:max_rows]:
            pdf.multi_cell(0, 4, _latin1(" | ".join(str(r.get(c, "")) for c in cols)[:300]),
                           new_x="LMARGIN", new_y="NEXT")
    if len(rows) > max_rows:
        pdf.set_font("Helvetica", "I", 8)
        pdf.cell(0, 5, f"... {len(rows) - max_rows} lignes supplementaires non affichees",
                 new_x="LMARGIN", new_y="NEXT")


def make_pdf(title: str, items: list) -> bytes:
    """items : liste de {"question": str, "answer": str, "rows": list}."""
    pdf = _Report()
    pdf.set_auto_page_break(auto=True, margin=15)
    pdf.add_page()
    pdf.set_font("Helvetica", "B", 16)
    pdf.multi_cell(0, 9, _latin1(title), new_x="LMARGIN", new_y="NEXT")
    pdf.set_font("Helvetica", "", 9)
    pdf.set_text_color(100, 100, 100)
    pdf.cell(0, 6, "Genere le " + datetime.now().strftime("%d/%m/%Y a %H:%M")
             + " - reponses issues du graphe de connaissances Neo4j et des KPI Gold",
             new_x="LMARGIN", new_y="NEXT")
    pdf.set_text_color(0, 0, 0)
    for i, item in enumerate(items, 1):
        pdf.ln(4)
        pdf.set_font("Helvetica", "B", 11)
        pdf.set_fill_color(235, 240, 245)
        pdf.multi_cell(0, 7, _latin1(f"Question {i} : {item['question']}"), fill=True,
                       new_x="LMARGIN", new_y="NEXT")
        pdf.ln(1)
        _write_markdown(pdf, item.get("answer", ""))
        _write_table(pdf, item.get("rows") or [])
    return bytes(pdf.output())
