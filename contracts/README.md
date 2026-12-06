# Data Contracts — Placoplatre RAG

Contrats de données au format YAML pour les 4 sources brutes du projet
(`data/raw/*.json`), plus un validateur Python (`src/validation/contract_validator.py`)
qui les fait respecter.

## Pourquoi

Les données sont générées par IA (Claude API) puis publiées dans Kafka avant
d'atterrir en Bronze sur Fabric. Sans garde-fou, un changement de format
silencieux côté générateur (ou un notebook Bronze→Silver mal aligné) casse
la couche Silver sans prévenir personne. Les data contracts posent
explicitement le schéma attendu (types, énumérations, bornes, unicité) et
les invariants métier (ex : `boards_rejected <= boards_produced`), et les
vérifient avant que la donnée n'entre dans le pipeline.

## Fichiers

| Contrat | Dataset | Clé primaire |
|---|---|---|
| `production_reports.contract.yaml` | Rapports de production par ligne/shift | `report_id` |
| `quality_alerts.contract.yaml` | Alertes qualité (seuils dépassés) | `alert_id` |
| `maintenance_tickets.contract.yaml` | Tickets de maintenance/incidents | `ticket_id` |
| `iot_sensors.contract.yaml` | Relevés de capteurs IoT | `sensor_id` |

Chaque contrat déclare : `fields` (nom, type, `required`, `nullable`,
`enum`, `pattern`, `min`/`max`), `primary_key`, un bloc `sla` indicatif
(fraîcheur, nombre minimum d'enregistrements), et `business_rules`.

Les `business_rules` supportent trois formes :
- `expression` : une expression Python évaluée sur chaque enregistrement
  (ex : `"boards_rejected <= boards_produced"`).
- `per_type_units` : mapping type → unité attendue (utilisé par
  `iot_sensors` pour vérifier que `sensor_type=temperature` implique
  `unit="C"`).
- `per_type_ranges` : plage physique plausible par type (ex : une
  température de capteur doit rester entre 0 et 200°C).

Toutes les règles métier ont été vérifiées manuellement contre les données
de référence avant d'être écrites ici — par exemple, une règle
"measured_value >= threshold_value" a été **écartée** pour `quality_alerts`
car elle est fausse pour `hardening_issue` (alerte quand la mesure est
*sous* le seuil) : mieux vaut un contrat incomplet qu'un contrat qui rejette
de la donnée valide.

## Utilisation

```bash
pip install -r contracts/requirements.txt

# Valide les 4 fichiers de data/raw/ contre leurs contrats
python src/validation/contract_validator.py

# S'arrête à la première violation
python src/validation/contract_validator.py --fail-fast

# Contre un autre répertoire (ex : sortie d'un run de test)
python src/validation/contract_validator.py --data-dir /chemin/vers/data
```

Code de sortie `0` si tout passe, `1` sinon — utilisable tel quel comme
tâche Airflow (`BashOperator`) entre `kafka_producer` et `bronze_to_silver`
pour bloquer la propagation d'une donnée non conforme vers Fabric. Pas
encore câblé dans `airflow/dags/placoplatre_pipeline.py` — à faire quand la
S1 avancera sur l'orchestration.

## Étendre un contrat

1. Éditer le fichier `*.contract.yaml` correspondant.
2. Relancer `python src/validation/contract_validator.py` contre
   `data/raw/` pour vérifier que la donnée de référence actuelle passe
   toujours.
3. Si une règle métier est ajoutée, la vérifier d'abord manuellement sur
   les données réelles (voir l'exemple `measured_value` ci-dessus) avant
   de l'écrire dans le contrat.
