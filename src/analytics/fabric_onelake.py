"""
Utilitaires partagés pour lire des tables Delta depuis un Lakehouse
Microsoft Fabric (via OneLake), en réutilisant la session `az login`
locale (pas de token manuel à copier/coller).

Le tenant a `FriendlyNameSupportDisabled` sur OneLake : les chemins
doivent utiliser le GUID du Lakehouse, pas son nom "amical". On résout
donc toujours le nom -> GUID via l'API REST Fabric avant d'accéder à
OneLake.
"""
from __future__ import annotations

import pandas as pd
import requests

ONELAKE_ACCOUNT_URL = "https://onelake.dfs.fabric.microsoft.com"
STORAGE_SCOPE = "https://storage.azure.com/.default"
FABRIC_API_SCOPE = "https://api.fabric.microsoft.com/.default"

# Dossiers système d'un Lakehouse (schéma par défaut), jamais de vraies tables
SYSTEM_FOLDERS = {"dbo"}


def get_credential():
    from azure.identity import DefaultAzureCredential

    print("Authentification Azure (via `az login`)...")
    return DefaultAzureCredential()


def get_lakehouse_id(credential, workspace_id: str, lakehouse_name: str) -> str:
    """Résout le nom d'un Lakehouse en son GUID via l'API REST Fabric."""
    token = credential.get_token(FABRIC_API_SCOPE).token
    url = f"https://api.fabric.microsoft.com/v1/workspaces/{workspace_id}/items"
    resp = requests.get(url, headers={"Authorization": f"Bearer {token}"}, timeout=30)
    resp.raise_for_status()
    items = resp.json().get("value", [])

    for item in items:
        if item.get("displayName") == lakehouse_name and item.get("type") == "Lakehouse":
            return item["id"]

    available = [f"{i.get('displayName')} ({i.get('type')})" for i in items]
    raise RuntimeError(
        f"Lakehouse '{lakehouse_name}' introuvable dans le workspace. "
        f"Items disponibles : {available}"
    )


def list_lakehouse_tables(credential, workspace_id: str, lakehouse_id: str) -> list[str]:
    from azure.storage.filedatalake import DataLakeServiceClient

    service_client = DataLakeServiceClient(ONELAKE_ACCOUNT_URL, credential=credential)
    file_system_client = service_client.get_file_system_client(workspace_id)

    tables_path = f"{lakehouse_id}/Tables"
    print(f"Découverte des tables dans {tables_path} ...")

    tables = []
    for path in file_system_client.get_paths(path=tables_path, recursive=False):
        if path.is_directory:
            name = path.name.split("/")[-1]
            if name not in SYSTEM_FOLDERS:
                tables.append(name)
    return sorted(tables)


def read_delta_table(
    credential, workspace_id: str, lakehouse_id: str, table_name: str
) -> pd.DataFrame:
    from deltalake import DeltaTable

    delta_path = (
        f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/"
        f"{lakehouse_id}/Tables/{table_name}"
    )
    bearer_token = credential.get_token(STORAGE_SCOPE).token
    storage_options = {"bearer_token": bearer_token, "use_fabric_endpoint": "true"}

    dt = DeltaTable(delta_path, storage_options=storage_options)
    return dt.to_pandas()
