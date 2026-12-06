"""
Contexte KPI additionnel : lit les tables agregees de DuckDB Gold
(exportees depuis Microsoft Fabric, cf. src/analytics/export_gold_to_duckdb.py)
pour donner au chatbot une vue chiffree globale, en complement du graphe Neo4j.

Les tables Gold sont petites (quelques lignes chacune) donc on les fournit
en entier comme contexte plutot que de construire un moteur NL -> SQL --
plus simple et plus fiable pour ce volume de donnees.

Les noms de table exacts ne sont PAS codes en dur : on les decouvre a chaque
appel via SHOW TABLES et on associe par mot-cle (production/quality/maintenance),
pour ne pas dependre d'un prefixe qui peut changer selon le script d'export.
"""
import os
import sys
from pathlib import Path

import duckdb
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(ROOT_DIR / ".env")

DUCKDB_PATH = os.getenv(
    "DUCKDB_GOLD_PATH", str(ROOT_DIR / "duckdb" / "placoplatre_gold.duckdb")
)

# mot-cle a chercher dans le nom de table -> etiquette lisible dans le contexte
KPI_KEYWORDS = {
    "production": "KPI de production (par ligne)",
    "quality": "KPI de qualite (par type d'alerte)",
    "maintenance": "KPI de maintenance (par machine)",
}


def get_kpi_context() -> str:
    """Renvoie le contenu complet des tables KPI Gold, formate en texte lisible."""
    if not Path(DUCKDB_PATH).exists():
        return "(Base DuckDB Gold introuvable, KPI agreges non disponibles.)"

    try:
        con = duckdb.connect(DUCKDB_PATH, read_only=True)
    except Exception as e:  # noqa: BLE001
        return f"(Erreur de connexion a DuckDB Gold : {e})"

    parts = []
    try:
        all_tables = [row[0] for row in con.execute("SHOW TABLES").fetchall()]
        for keyword, label in KPI_KEYWORDS.items():
            matches = [t for t in all_tables if keyword in t.lower()]
            if not matches:
                parts.append(f"{label} : table introuvable (tables disponibles : {all_tables})")
                continue
            table = matches[0]
            try:
                rows = con.execute(f"SELECT * FROM {table}").fetchdf()
                parts.append(f"{label} (table `{table}`) :\n{rows.to_string(index=False)}")
            except Exception as e:  # noqa: BLE001
                parts.append(f"{label} (table `{table}`) : erreur de lecture ({e})")
    finally:
        con.close()

    return "\n\n".join(parts)


def main() -> int:
    print(get_kpi_context())
    return 0


if __name__ == "__main__":
    sys.exit(main())
