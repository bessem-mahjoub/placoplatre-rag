#!/usr/bin/env python3
"""
Data Contract Validator — Placoplatre RAG (PFE Data Engineering)

Valide les fichiers JSON bruts (data/raw/*.json) contre leurs contrats de
données YAML (contracts/*.contract.yaml) : présence des champs requis,
types, énumérations, patterns, bornes numériques, unicité de la clé
primaire, et règles métier (expression Python évaluée sur chaque
enregistrement, ou mapping per_type_units / per_type_ranges).

Usage:
    python src/validation/contract_validator.py
    python src/validation/contract_validator.py --fail-fast
    python src/validation/contract_validator.py --contracts-dir contracts --data-dir data/raw

Code de sortie : 0 si tous les datasets respectent leur contrat, 1 sinon.
Pensé pour tourner en standalone ou comme tâche Airflow (data quality gate)
entre `kafka_producer` et `bronze_to_silver`.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from datetime import datetime
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONTRACTS_DIR = REPO_ROOT / "contracts"
DEFAULT_DATA_DIR = REPO_ROOT / "data" / "raw"

# Fonctions autorisées dans les expressions de business_rules (eval restreint).
SAFE_FUNCS = {"abs": abs, "min": min, "max": max, "len": len, "round": round}


def load_yaml(path: Path) -> dict:
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def load_json(path: Path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def check_type(value, expected: str) -> bool:
    if expected == "string":
        return isinstance(value, str)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "float":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if expected == "boolean":
        return isinstance(value, bool)
    if expected == "array":
        return isinstance(value, list)
    if expected == "datetime":
        return isinstance(value, str)
    return True


def validate_field(record: dict, field: dict, idx: int, dataset: str, violations: list[str]) -> None:
    name = field["name"]
    present = name in record and record[name] is not None
    if not present:
        if field.get("required", False) and not field.get("nullable", False):
            violations.append(f"[{dataset}][record {idx}] champ requis manquant : {name}")
        return

    value = record[name]
    if not check_type(value, field["type"]):
        violations.append(
            f"[{dataset}][record {idx}] type invalide pour {name} : "
            f"attendu {field['type']}, reçu {type(value).__name__} ({value!r})"
        )
        return

    if field["type"] == "datetime" and field.get("format"):
        try:
            datetime.strptime(value, field["format"])
        except ValueError:
            violations.append(f"[{dataset}][record {idx}] format de date invalide pour {name} : {value!r}")

    if "enum" in field and value not in field["enum"]:
        violations.append(
            f"[{dataset}][record {idx}] valeur hors énumération pour {name} : "
            f"{value!r} (attendu un de {field['enum']})"
        )

    if "pattern" in field and isinstance(value, str) and not re.match(field["pattern"], value):
        violations.append(f"[{dataset}][record {idx}] {name} ne respecte pas le pattern {field['pattern']} : {value!r}")

    if "min" in field and isinstance(value, (int, float)) and value < field["min"]:
        violations.append(f"[{dataset}][record {idx}] {name}={value} < min autorisé ({field['min']})")

    if "max" in field and isinstance(value, (int, float)) and value > field["max"]:
        violations.append(f"[{dataset}][record {idx}] {name}={value} > max autorisé ({field['max']})")


def eval_expression_rule(record: dict, fields: list[dict], rule: dict, idx: int, dataset: str, violations: list[str]) -> None:
    # Complète le record avec None pour tout champ du contrat absent, pour que
    # les expressions référençant des champs optionnels ne lèvent pas de NameError.
    safe_record = {f["name"]: record.get(f["name"]) for f in fields}
    try:
        ok = eval(rule["expression"], {"__builtins__": {}, **SAFE_FUNCS}, safe_record)  # noqa: S307
    except Exception as e:
        violations.append(f"[{dataset}][record {idx}] règle métier '{rule['name']}' non évaluable : {e}")
        return
    if not ok:
        violations.append(
            f"[{dataset}][record {idx}] règle métier violée : {rule['name']} — {rule.get('description', '').strip()}"
        )


def check_per_type_units(records: list[dict], rule: dict, dataset: str, violations: list[str]) -> None:
    mapping = rule["per_type_units"]
    type_field = "sensor_type"  # seul dataset concerné actuellement
    for idx, rec in enumerate(records):
        t = rec.get(type_field)
        expected_unit = mapping.get(t)
        if expected_unit is not None and rec.get("unit") != expected_unit:
            violations.append(
                f"[{dataset}][record {idx}] unit={rec.get('unit')!r} incohérent avec {type_field}={t!r} "
                f"(attendu {expected_unit!r})"
            )


def check_per_type_ranges(records: list[dict], rule: dict, dataset: str, violations: list[str]) -> None:
    ranges = rule["per_type_ranges"]
    type_field = "sensor_type"
    for idx, rec in enumerate(records):
        t = rec.get(type_field)
        spec = ranges.get(t)
        val = rec.get("value")
        if spec is not None and val is not None and not (spec["min"] <= val <= spec["max"]):
            violations.append(
                f"[{dataset}][record {idx}] value={val} hors plage physique pour {type_field}={t!r} "
                f"({spec['min']}–{spec['max']})"
            )


def validate_business_rules(records: list[dict], fields: list[dict], rules: list[dict], dataset: str, violations: list[str]) -> None:
    for rule in rules:
        if "expression" in rule:
            for idx, rec in enumerate(records):
                eval_expression_rule(rec, fields, rule, idx, dataset, violations)
        elif "per_type_units" in rule:
            check_per_type_units(records, rule, dataset, violations)
        elif "per_type_ranges" in rule:
            check_per_type_ranges(records, rule, dataset, violations)


def validate_dataset(contract_path: Path, data_path: Path) -> tuple[str, list[str], int]:
    contract = load_yaml(contract_path)
    dataset = contract["dataset"]
    records = load_json(data_path)
    violations: list[str] = []

    if not isinstance(records, list):
        return dataset, [f"[{dataset}] le fichier de données doit être une liste d'enregistrements"], 0

    fields = contract.get("fields", [])
    for idx, rec in enumerate(records):
        for field in fields:
            validate_field(rec, field, idx, dataset, violations)

    validate_business_rules(records, fields, contract.get("business_rules", []), dataset, violations)

    pk = contract.get("primary_key")
    if pk:
        seen: dict = {}
        for idx, rec in enumerate(records):
            key = rec.get(pk)
            if key in seen:
                violations.append(f"[{dataset}][record {idx}] clé primaire dupliquée {pk}={key!r} (déjà vu au record {seen[key]})")
            else:
                seen[key] = idx

    sla = contract.get("sla", {})
    min_records = sla.get("min_records_per_run")
    if min_records is not None and len(records) < min_records:
        violations.append(f"[{dataset}] SLA non respecté : {len(records)} enregistrement(s) < minimum {min_records}")

    return dataset, violations, len(records)


def main() -> None:
    parser = argparse.ArgumentParser(description="Valide les fichiers JSON contre leurs data contracts YAML.")
    parser.add_argument("--contracts-dir", default=str(DEFAULT_CONTRACTS_DIR))
    parser.add_argument("--data-dir", default=str(DEFAULT_DATA_DIR))
    parser.add_argument("--fail-fast", action="store_true", help="Arrête à la première violation trouvée")
    args = parser.parse_args()

    contracts_dir = Path(args.contracts_dir)
    data_dir = Path(args.data_dir)

    contract_files = sorted(contracts_dir.glob("*.contract.yaml"))
    if not contract_files:
        print(f"Aucun contrat trouvé dans {contracts_dir}")
        sys.exit(1)

    total_violations = 0
    for cpath in contract_files:
        contract = load_yaml(cpath)
        data_filename = contract.get("data_file", contract["dataset"] + ".json")
        dpath = data_dir / data_filename
        if not dpath.exists():
            print(f"⚠️  {contract['dataset']} : fichier de données introuvable ({dpath})")
            continue

        dataset, violations, n = validate_dataset(cpath, dpath)
        status = "✅ OK" if not violations else f"❌ {len(violations)} violation(s)"
        print(f"{dataset} ({n} enregistrements) : {status}")
        for v in violations:
            print(f"   - {v}")

        total_violations += len(violations)
        if violations and args.fail_fast:
            break

    print()
    if total_violations:
        print(f"❌ Validation échouée : {total_violations} violation(s) au total.")
        sys.exit(1)

    print("✅ Tous les datasets respectent leurs contrats.")
    sys.exit(0)


if __name__ == "__main__":
    main()
