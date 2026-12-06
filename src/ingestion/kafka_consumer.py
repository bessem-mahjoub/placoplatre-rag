"""
Placoplatre RAG Platform — Kafka Consumer (Kafka -> ADLS Gen2 -> Bronze)

Lit les 4 topics Kafka alimentés par kafka_producer.py et écrit chaque topic
sous forme d'un fichier JSON dans ADLS Gen2 (placoplatrestorage /
placoplatre-data / Raw/). Ce dossier est exposé dans le Lakehouse
LH_Placoplatre_Bronze via un shortcut ADLS Gen2 (Files/Raw), lu ensuite par
le notebook NB_001_Bronze_to_Silver.

Bronze en mode "ajout" : chaque run écrit de NOUVEAUX fichiers horodatés
(ex. raw/production_reports_20261004_150212.json) au lieu d'écraser les
précédents. NB_001 lit Files/Raw/*production_reports* et récupère donc
tout l'historique.

Fonctionnement "batch sur un flux" (adapté à une tâche Airflow) :
- groupe de consommateurs dédié -> seuls les messages non encore traités sont lus ;
- la lecture s'arrête après CONSUMER_TIMEOUT_MS sans nouveau message ;
- les offsets ne sont committés qu'APRÈS l'écriture réussie dans ADLS
  (si l'upload échoue, les messages seront relus au prochain run).
"""

import json
import os
from collections import OrderedDict
from datetime import datetime, timezone

from azure.storage.filedatalake import DataLakeServiceClient
from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

# ─── CONFIG ───────────────────────────────────────────────
KAFKA_BROKER        = os.getenv("KAFKA_BROKER", "kafka:9092")   # depuis l'host Windows : localhost:29092
GROUP_ID            = "placoplatre-bronze-loader"
CONSUMER_TIMEOUT_MS = 15000

ADLS_CONN_STR   = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
ADLS_CONTAINER  = os.getenv("ADLS_CONTAINER", "placoplatre-data")
ADLS_DIRECTORY  = os.getenv("ADLS_DIRECTORY", "Raw")   # majuscule : ADLS est sensible à la casse (cible du shortcut Bronze)

# topic Kafka -> préfixe du fichier lu par NB_001 (Files/Raw/*<préfixe>*)
TOPIC_TO_FILE = {
    "production-events"  : "production_reports",
    "quality-alerts"     : "quality_alerts",
    "maintenance-tickets": "maintenance_tickets",
    "iot-sensors"        : "iot_sensors",
}
# ──────────────────────────────────────────────────────────


def create_consumer():
    """Consommateur Kafka abonné aux 4 topics, commit manuel des offsets."""
    return KafkaConsumer(
        *TOPIC_TO_FILE.keys(),
        bootstrap_servers=KAFKA_BROKER,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=CONSUMER_TIMEOUT_MS,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )


def consume_all(consumer):
    """Lit tous les messages disponibles, regroupés par topic.
    Déduplication par clé (identifiant métier) : la dernière version gagne."""
    batches = {topic: OrderedDict() for topic in TOPIC_TO_FILE}

    for msg in consumer:
        key = msg.key or f"{msg.partition}-{msg.offset}"
        batches[msg.topic][key] = msg.value

    return {topic: list(records.values()) for topic, records in batches.items()}


def upload_to_adls(batches):
    """Écrit un NOUVEAU fichier JSON horodaté par topic dans ADLS Gen2 (aucun écrasement)."""
    if not ADLS_CONN_STR:
        raise RuntimeError("AZURE_STORAGE_CONNECTION_STRING manquant dans le .env")

    service   = DataLakeServiceClient.from_connection_string(ADLS_CONN_STR)
    container = service.get_file_system_client(ADLS_CONTAINER)
    run_tag   = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

    for topic, records in batches.items():
        filename = f"{TOPIC_TO_FILE[topic]}_{run_tag}.json"
        if not records:
            print(f"    [!] {topic} : aucun nouveau message -> aucun fichier écrit")
            continue

        path = f"{ADLS_DIRECTORY}/{filename}"
        data = json.dumps(records, ensure_ascii=False, indent=2).encode("utf-8")
        container.get_file_client(path).upload_data(data, overwrite=True)   # nom horodaté unique : aucun fichier existant écrasé
        print(f"  ✅ {topic:<20} -> {len(records):>3} records -> {ADLS_CONTAINER}/{path}")


# ─── MAIN ─────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 55)
    print("  Placoplatre RAG Platform — Kafka Consumer")
    print(f"  Broker : {KAFKA_BROKER}  |  Group : {GROUP_ID}")
    print("=" * 55)

    consumer = create_consumer()
    batches  = consume_all(consumer)

    total = sum(len(r) for r in batches.values())
    print(f"\nMessages lus : {total}")

    if total == 0:
        consumer.close()
        raise RuntimeError("Aucun message lu dans Kafka : rien à charger dans Bronze.")

    upload_to_adls(batches)

    consumer.commit()   # offsets validés seulement après un upload réussi
    consumer.close()

    print()
    print("=" * 55)
    print(f"  Total chargé dans ADLS (Bronze) : {total} records")
    print("=" * 55)
