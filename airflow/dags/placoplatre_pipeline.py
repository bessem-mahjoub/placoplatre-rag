from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import os
import time

default_args = {
    'owner': 'Bessem',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def trigger_fabric_notebook(notebook_id, poll_seconds=20, timeout_minutes=30):
    """Lance un notebook Fabric puis ATTEND sa fin.

    L'API Fabric répond 202 dès que le job est accepté : sans attente, Airflow
    passerait à la tâche suivante alors que le notebook tourne encore
    (ex. NB_002 calculerait Gold sur un Silver pas encore à jour).
    On interroge donc l'URL de suivi (en-tête Location) jusqu'au statut final.
    """
    workspace_id = os.getenv("FABRIC_WORKSPACE_ID")
    token = os.getenv("FABRIC_TOKEN")

    url = f"https://api.fabric.microsoft.com/v1/workspaces/{workspace_id}/items/{notebook_id}/jobs/instances?jobType=RunNotebook"

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }

    response = requests.post(url, headers=headers)

    if response.status_code not in [200, 202]:
        raise Exception(f"❌ Erreur : {response.status_code} — {response.text}")

    print(f"✅ Notebook {notebook_id} déclenché, attente de la fin d'exécution...")

    status_url = response.headers.get("Location")
    if not status_url:
        raise Exception("❌ Pas d'URL de suivi (en-tête Location) renvoyée par Fabric.")

    deadline = time.time() + timeout_minutes * 60
    while time.time() < deadline:
        time.sleep(poll_seconds)
        r = requests.get(status_url, headers=headers)
        if r.status_code != 200:
            raise Exception(f"❌ Suivi du job impossible : {r.status_code} — {r.text}")

        status = r.json().get("status")
        print(f"   ... statut du notebook : {status}")

        if status == "Completed":
            print(f"✅ Notebook {notebook_id} terminé avec succès !")
            return
        if status in ("Failed", "Cancelled", "Deduped"):
            raise Exception(f"❌ Notebook {notebook_id} terminé en échec ({status}) : {r.json().get('failureReason')}")

    raise Exception(f"❌ Notebook {notebook_id} toujours en cours après {timeout_minutes} min.")


with DAG(
    dag_id='placoplatre_pipeline',
    default_args=default_args,
    description='Pipeline complet : génération données → Kafka → ADLS/Bronze → Silver → Gold',
    schedule_interval='@daily',
    start_date=datetime(2026, 7, 2),
    catchup=False,
    tags=['placoplatre', 'data-engineering'],
) as dag:

    generate_data = BashOperator(
        task_id='generate_data',
        bash_command='python /opt/airflow/dags/src/data_generator.py',
        cwd='/opt/airflow',
    )

    kafka_producer = BashOperator(
        task_id='kafka_producer',
        bash_command='python /opt/airflow/dags/src/kafka_producer.py',
        cwd='/opt/airflow',
    )

    kafka_consumer = BashOperator(
        task_id='kafka_consumer',
        bash_command='python /opt/airflow/dags/src/kafka_consumer.py',
        cwd='/opt/airflow',
    )

    bronze_to_silver = PythonOperator(
        task_id='bronze_to_silver',
        python_callable=trigger_fabric_notebook,
        op_args=["eea71aae-7461-4d1a-a7ed-adacbd25f9ff"],
    )

    silver_to_gold = PythonOperator(
        task_id='silver_to_gold',
        python_callable=trigger_fabric_notebook,
        op_args=["2c19a7d2-a003-4e82-8f2c-0fc6173e22e3"],
    )

    generate_data >> kafka_producer >> kafka_consumer >> bronze_to_silver >> silver_to_gold