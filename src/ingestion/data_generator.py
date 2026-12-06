"""
data_generator.py
Generates synthetic industrial data for Placoplatre RAG Platform
using Claude API — saves to data/raw/ as JSON files
"""

import anthropic
import json
import os
import random
from datetime import datetime, timedelta
from dotenv import load_dotenv

# Load API key from .env
load_dotenv()

client = anthropic.Anthropic(api_key=os.getenv("ANTHROPIC_API_KEY"))

# ─── CONFIG ───────────────────────────────────────────────
LINES       = ["L1", "L2", "L3", "L4"]
MACHINES    = ["M1", "M2", "M3", "M4", "M5"]
PRODUCTS    = ["BA13", "BA18", "BA25", "FireStop", "AquaBoard"]
OUTPUT_DIR  = "data/raw"
# ──────────────────────────────────────────────────────────

os.makedirs(OUTPUT_DIR, exist_ok=True)


# ─── IDENTIFIANTS UNIQUES ENTRE LES RUNS ──────────────────
# Bronze conserve l'historique (un fichier par run) : chaque run doit donc
# produire des identifiants qui n'existent pas encore. Claude génère le
# contenu, Python attribue les identifiants à partir d'un compteur persistant.
# Les formats restent conformes aux Data Contracts (RPT-AAAA-NNNN, SNS-NNNN...).
COUNTER_FILE = "data/id_counters.json"
ID_FORMATS = {
    # clé         : (champ,       format,                          premier numéro)
    "production" : ("report_id", "RPT-{year}-{n:04d}", 1),
    "alerts"     : ("alert_id",  "ALT-{year}-{n:04d}", 1),
    "tickets"    : ("ticket_id", "TKT-{year}-{n:04d}", 1),
    "iot"        : ("sensor_id", "SNS-{n:04d}",        1001),  # SNS-0001..0030 = jeu initial
}


def assign_unique_ids(data, kind):
    """Remplace les identifiants générés par Claude par des identifiants uniques."""
    field, fmt, first = ID_FORMATS[kind]
    year = datetime.now().year

    counters = {}
    if os.path.exists(COUNTER_FILE):
        with open(COUNTER_FILE, "r", encoding="utf-8") as f:
            counters = json.load(f)
    key = f"{kind}_{year}" if "{year}" in fmt else kind
    n = counters.get(key, first - 1)

    for record in data:
        n += 1
        record[field] = fmt.format(year=year, n=n)

    counters[key] = n
    with open(COUNTER_FILE, "w", encoding="utf-8") as f:
        json.dump(counters, f, indent=2)
    return data


def parse_json(text):
    """Parse JSON from Claude response, handles markdown code blocks."""
    raw = text.strip()
    if raw.startswith("```"):
        parts = raw.split("```")
        for part in parts:
            part = part.strip()
            if part.startswith("json"):
                part = part[4:].strip()
            if part.startswith("[") or part.startswith("{"):
                raw = part
                break
    return json.loads(raw)


def random_date(days_back=30):
    """Generate a random date within the last N days."""
    base = datetime.now()
    delta = timedelta(days=random.randint(0, days_back),
                      hours=random.randint(0, 23),
                      minutes=random.randint(0, 59))
    return (base - delta).strftime("%Y-%m-%d %H:%M:%S")


# ─── DATES RÉPARTIES SUR TOUTE L'ANNÉE ────────────────────
# Claude a tendance à tout dater sur les derniers jours : on redistribue les
# timestamps sur les 12 derniers mois pour couvrir les 4 saisons (le graphe
# relie chaque événement à sa Saison). Pour les rapports de production, l'heure
# reste cohérente avec l'équipe (shift). Format conforme aux Data Contracts.
DAYS_SPREAD = 365
SHIFT_HOURS = {"morning": range(6, 14), "afternoon": range(14, 22), "night": [22, 23, 0, 1, 2, 3, 4, 5]}


def assign_spread_timestamps(data):
    """Remplace les timestamps par des dates aléatoires sur les 12 derniers mois."""
    now = datetime.now()
    for record in data:
        day = now - timedelta(days=random.randint(0, DAYS_SPREAD))
        hours = SHIFT_HOURS.get(record.get("shift"), range(0, 24))
        ts = day.replace(hour=random.choice(list(hours)),
                         minute=random.randint(0, 59),
                         second=random.randint(0, 59))
        if ts > now:                      # jamais dans le futur
            ts -= timedelta(days=1)
        record["timestamp"] = ts.strftime("%Y-%m-%d %H:%M:%S")
    return data


# ─── 1. PRODUCTION REPORTS ────────────────────────────────
def generate_production_reports(n=50):
    print(f"[1/4] Generating {n} production reports...")

    prompt = f"""
    Generate {n} realistic daily production reports for a plasterboard factory.
    Each report must be a JSON object with these exact fields:
    - report_id: string (format: RPT-2025-XXXX)
    - timestamp: string (format: YYYY-MM-DD HH:MM:SS, within last 30 days)
    - line_id: one of {LINES}
    - product_type: one of {PRODUCTS}
    - boards_produced: integer between 800 and 3000
    - boards_rejected: integer between 0 and 100
    - defect_rate: float between 0.0 and 0.08
    - shift: one of ["morning", "afternoon", "night"]
    - operator_id: string (format: OP-XXX)
    - notes: string (1-2 sentences about production, in French)

    Return ONLY a valid JSON array. No explanation, no markdown, no code blocks.
    Start directly with [ and end with ]
    """

    response = client.messages.create(
        model="claude-haiku-4-5",
        max_tokens=8000,
        messages=[{"role": "user", "content": prompt}]
    )

    data = assign_unique_ids(assign_spread_timestamps(parse_json(response.content[0].text)), "production")
    path = os.path.join(OUTPUT_DIR, "production_reports.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

    print(f"    Saved {len(data)} production reports -> {path}")
    return data


# ─── 2. QUALITY ALERTS ────────────────────────────────────
def generate_quality_alerts(n=40):
    print(f"[2/4] Generating {n} quality alerts...")

    prompt = f"""
    Generate {n} realistic quality control alerts for a plasterboard factory.
    Each alert must be a JSON object with these exact fields:
    - alert_id: string (format: ALT-2025-XXXX)
    - timestamp: string (format: YYYY-MM-DD HH:MM:SS, within last 30 days)
    - line_id: one of {LINES}
    - product_type: one of {PRODUCTS}
    - alert_type: one of ["humidity_excess", "thickness_deviation", "surface_defect", "weight_anomaly", "hardening_issue"]
    - severity: one of ["low", "medium", "high", "critical"]
    - measured_value: float
    - threshold_value: float
    - unit: string (e.g. "%", "mm", "kg/m2")
    - resolved: boolean
    - resolution_time_minutes: integer or null if not resolved
    - description: string (2-3 sentences in French)

    Return ONLY a valid JSON array. No explanation, no markdown, no code blocks.
    Start directly with [ and end with ]
    """

    response = client.messages.create(
        model="claude-haiku-4-5",
        max_tokens=8000,
        messages=[{"role": "user", "content": prompt}]
    )

    data = assign_unique_ids(assign_spread_timestamps(parse_json(response.content[0].text)), "alerts")
    path = os.path.join(OUTPUT_DIR, "quality_alerts.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

    print(f"    Saved {len(data)} quality alerts -> {path}")
    return data


# ─── 3. MAINTENANCE TICKETS ───────────────────────────────
def generate_maintenance_tickets(n=30):
    print(f"[3/4] Generating {n} maintenance tickets...")

    prompt = f"""
    Generate {n} realistic maintenance tickets for a plasterboard factory.
    Each ticket must be a JSON object with these exact fields:
    - ticket_id: string (format: TKT-2025-XXXX)
    - timestamp: string (format: YYYY-MM-DD HH:MM:SS, within last 30 days)
    - machine_id: one of {MACHINES}
    - line_id: one of {LINES}
    - incident_type: one of ["breakdown", "preventive", "corrective", "emergency"]
    - priority: one of ["low", "medium", "high", "urgent"]
    - status: one of ["open", "in_progress", "closed"]
    - downtime_hours: float between 0.5 and 24.0
    - technician_id: string (format: TECH-XXX)
    - root_cause: string (1-2 sentences in French)
    - action_taken: string (1-2 sentences in French)
    - parts_replaced: list of strings (can be empty list)
    - cost_euros: float between 50 and 5000

    Return ONLY a valid JSON array. No explanation, no markdown, no code blocks.
    Start directly with [ and end with ]
    """

    response = client.messages.create(
        model="claude-haiku-4-5",
        max_tokens=8000,
        messages=[{"role": "user", "content": prompt}]
    )

    data = assign_unique_ids(assign_spread_timestamps(parse_json(response.content[0].text)), "tickets")
    path = os.path.join(OUTPUT_DIR, "maintenance_tickets.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

    print(f"    Saved {len(data)} maintenance tickets -> {path}")
    return data


# ─── 4. IOT SENSOR LOGS ───────────────────────────────────
def generate_iot_sensors(n=100):
    print(f"[4/4] Generating {n} IoT sensor readings...")

    prompt = f"""
    Generate {n} realistic IoT sensor readings for a plasterboard factory.
    Each reading must be a JSON object with these exact fields:
    - sensor_id: string (format: SNS-XXXX)
    - timestamp: string (format: YYYY-MM-DD HH:MM:SS, within last 7 days)
    - line_id: one of {LINES}
    - machine_id: one of {MACHINES}
    - sensor_type: one of ["temperature", "pressure", "humidity", "vibration", "speed"]
    - value: float
    - unit: string ("C", "bar", "%", "mm/s", "rpm")
    - status: one of ["normal", "warning", "critical"]
    - anomaly_detected: boolean

    Realistic ranges:
    - temperature: 20-180 C (critical above 150)
    - pressure: 1.0-6.0 bar (critical above 5.0)
    - humidity: 30-80% (critical above 70)
    - vibration: 0.1-15.0 mm/s (critical above 10)
    - speed: 100-3000 rpm (critical above 2500)

    Return ONLY a valid JSON array. No explanation, no markdown, no code blocks.
    Start directly with [ and end with ]
    """

    response = client.messages.create(
        model="claude-haiku-4-5",
        max_tokens=8000,
        messages=[{"role": "user", "content": prompt}]
    )

    data = assign_unique_ids(assign_spread_timestamps(parse_json(response.content[0].text)), "iot")
    path = os.path.join(OUTPUT_DIR, "iot_sensors.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

    print(f"    Saved {len(data)} IoT sensor readings -> {path}")
    return data


# ─── MAIN ─────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 55)
    print("  Placoplatre RAG Platform — Data Generator")
    print("  Powered by Claude API")
    print("=" * 55)

    production  = generate_production_reports(n=20)
    alerts      = generate_quality_alerts(n=15)
    tickets     = generate_maintenance_tickets(n=15)
    sensors     = generate_iot_sensors(n=30)

    print()
    print("=" * 55)
    print("  Generation complete!")
    print(f"  Production reports  : {len(production)}")
    print(f"  Quality alerts      : {len(alerts)}")
    print(f"  Maintenance tickets : {len(tickets)}")
    print(f"  IoT sensor readings : {len(sensors)}")
    print(f"  All saved in        : data/raw/")
    print("=" * 55)