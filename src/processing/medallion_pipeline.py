"""
medallion_pipeline.py
Reads JSON files from data/raw/ and builds Delta Lake
Bronze → Silver → Gold architecture
"""

import os
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, current_timestamp, lit,
    avg, count, sum, max, min, round
)
from pyspark.sql.types import *
from delta import configure_spark_with_delta_pip

# ─── CONFIG ───────────────────────────────────────────────
RAW_DIR    = "data/raw"
BRONZE_DIR = "data/bronze"
SILVER_DIR = "data/silver"
GOLD_DIR   = "data/gold"
# ──────────────────────────────────────────────────────────


def create_spark_session():
    """Create Spark session with Delta Lake support."""
    print("Starting Spark session...")
    builder = (
        SparkSession.builder
        .appName("Placoplatre-Medallion-Pipeline")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.memory", "2g")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    print("Spark session started!")
    return spark


# ═══════════════════════════════════════════════════════════
# BRONZE LAYER — Raw ingestion
# ═══════════════════════════════════════════════════════════

def bronze_ingest(spark):
    """Ingest raw JSON files into Bronze Delta tables."""
    print("\n[BRONZE] Ingesting raw data...")

    files = {
        "production_reports" : "production_reports.json",
        "quality_alerts"     : "quality_alerts.json",
        "maintenance_tickets": "maintenance_tickets.json",
        "iot_sensors"        : "iot_sensors.json",
    }

    for table_name, filename in files.items():
        path = os.path.join(RAW_DIR, filename)
        output = os.path.join(BRONZE_DIR, table_name)

        # Read JSON
        df = spark.read.option("multiline", "true").json(path)

        # Add metadata columns
        df = df.withColumn("_ingested_at", current_timestamp())
        df = df.withColumn("_source_file", lit(filename))

        # Write as Delta
        df.write.format("delta").mode("overwrite").save(output)

        print(f"  ✅ Bronze: {table_name} → {df.count()} rows → {output}")

    print("[BRONZE] Done!")


# ═══════════════════════════════════════════════════════════
# SILVER LAYER — Cleaned & validated
# ═══════════════════════════════════════════════════════════

def silver_transform(spark):
    """Clean and validate Bronze data into Silver tables."""
    print("\n[SILVER] Cleaning and validating data...")

    # ── Production Reports ──────────────────────────────
    bronze_prod = spark.read.format("delta").load(
        os.path.join(BRONZE_DIR, "production_reports")
    )

    silver_prod = (
        bronze_prod
        .filter(col("boards_produced") > 0)
        .filter(col("defect_rate").between(0.0, 1.0))
        .withColumn("defect_rate",
            round(col("boards_rejected") / col("boards_produced"), 4))
        .withColumn("quality_status",
            when(col("defect_rate") < 0.02, "good")
            .when(col("defect_rate") < 0.05, "warning")
            .otherwise("critical"))
        .withColumn("_processed_at", current_timestamp())
        .dropDuplicates(["report_id"])
    )

    silver_prod.write.format("delta").mode("overwrite").save(
        os.path.join(SILVER_DIR, "production_reports")
    )
    print(f"  ✅ Silver: production_reports → {silver_prod.count()} rows")

    # ── Quality Alerts ──────────────────────────────────
    bronze_alerts = spark.read.format("delta").load(
        os.path.join(BRONZE_DIR, "quality_alerts")
    )

    silver_alerts = (
        bronze_alerts
        .filter(col("severity").isin(["low", "medium", "high", "critical"]))
        .withColumn("is_critical",
            when(col("severity") == "critical", True).otherwise(False))
        .withColumn("_processed_at", current_timestamp())
        .dropDuplicates(["alert_id"])
    )

    silver_alerts.write.format("delta").mode("overwrite").save(
        os.path.join(SILVER_DIR, "quality_alerts")
    )
    print(f"  ✅ Silver: quality_alerts → {silver_alerts.count()} rows")

    # ── Maintenance Tickets ─────────────────────────────
    bronze_tickets = spark.read.format("delta").load(
        os.path.join(BRONZE_DIR, "maintenance_tickets")
    )

    silver_tickets = (
        bronze_tickets
        .filter(col("downtime_hours") > 0)
        .filter(col("cost_euros") > 0)
        .withColumn("is_emergency",
            when(col("incident_type") == "emergency", True).otherwise(False))
        .withColumn("_processed_at", current_timestamp())
        .dropDuplicates(["ticket_id"])
    )

    silver_tickets.write.format("delta").mode("overwrite").save(
        os.path.join(SILVER_DIR, "maintenance_tickets")
    )
    print(f"  ✅ Silver: maintenance_tickets → {silver_tickets.count()} rows")

    # ── IoT Sensors ─────────────────────────────────────
    bronze_iot = spark.read.format("delta").load(
        os.path.join(BRONZE_DIR, "iot_sensors")
    )

    silver_iot = (
        bronze_iot
        .filter(col("value").isNotNull())
        .withColumn("alert_level",
            when(col("status") == "critical", 3)
            .when(col("status") == "warning", 2)
            .otherwise(1))
        .withColumn("_processed_at", current_timestamp())
        .dropDuplicates(["sensor_id", "timestamp"])
    )

    silver_iot.write.format("delta").mode("overwrite").save(
        os.path.join(SILVER_DIR, "iot_sensors")
    )
    print(f"  ✅ Silver: iot_sensors → {silver_iot.count()} rows")

    print("[SILVER] Done!")


# ═══════════════════════════════════════════════════════════
# GOLD LAYER — KPIs & RAG-ready aggregates
# ═══════════════════════════════════════════════════════════

def gold_aggregate(spark):
    """Build Gold KPI tables ready for RAG and dashboards."""
    print("\n[GOLD] Building KPI aggregates...")

    # ── KPI: Production by line ─────────────────────────
    silver_prod = spark.read.format("delta").load(
        os.path.join(SILVER_DIR, "production_reports")
    )

    gold_prod_kpi = (
        silver_prod
        .groupBy("line_id", "product_type")
        .agg(
            count("report_id").alias("total_reports"),
            round(avg("boards_produced"), 0).alias("avg_boards_produced"),
            round(avg("defect_rate"), 4).alias("avg_defect_rate"),
            sum("boards_rejected").alias("total_rejected"),
            round(avg(
                when(col("quality_status") == "good", 1).otherwise(0)
            ) * 100, 1).alias("good_quality_pct")
        )
    )

    gold_prod_kpi.write.format("delta").mode("overwrite").save(
        os.path.join(GOLD_DIR, "production_kpi")
    )
    print(f"  ✅ Gold: production_kpi → {gold_prod_kpi.count()} rows")

    # ── KPI: Alerts summary ─────────────────────────────
    silver_alerts = spark.read.format("delta").load(
        os.path.join(SILVER_DIR, "quality_alerts")
    )

    gold_alerts_kpi = (
        silver_alerts
        .groupBy("line_id", "alert_type", "severity")
        .agg(
            count("alert_id").alias("total_alerts"),
            round(avg(
                when(col("resolved") == True, 1).otherwise(0)
            ) * 100, 1).alias("resolution_rate_pct"),
            round(avg("resolution_time_minutes"), 0).alias("avg_resolution_minutes")
        )
    )

    gold_alerts_kpi.write.format("delta").mode("overwrite").save(
        os.path.join(GOLD_DIR, "alerts_kpi")
    )
    print(f"  ✅ Gold: alerts_kpi → {gold_alerts_kpi.count()} rows")

    # ── KPI: Maintenance summary ─────────────────────────
    silver_tickets = spark.read.format("delta").load(
        os.path.join(SILVER_DIR, "maintenance_tickets")
    )

    gold_maintenance_kpi = (
        silver_tickets
        .groupBy("machine_id", "line_id", "incident_type")
        .agg(
            count("ticket_id").alias("total_incidents"),
            round(avg("downtime_hours"), 2).alias("avg_downtime_hours"),
            round(sum("cost_euros"), 2).alias("total_cost_euros"),
            round(avg("cost_euros"), 2).alias("avg_cost_euros")
        )
    )

    gold_maintenance_kpi.write.format("delta").mode("overwrite").save(
        os.path.join(GOLD_DIR, "maintenance_kpi")
    )
    print(f"  ✅ Gold: maintenance_kpi → {gold_maintenance_kpi.count()} rows")

    # ── KPI: IoT anomalies ───────────────────────────────
    silver_iot = spark.read.format("delta").load(
        os.path.join(SILVER_DIR, "iot_sensors")
    )

    gold_iot_kpi = (
        silver_iot
        .groupBy("line_id", "machine_id", "sensor_type")
        .agg(
            count("sensor_id").alias("total_readings"),
            round(avg("value"), 2).alias("avg_value"),
            round(max("value"), 2).alias("max_value"),
            round(min("value"), 2).alias("min_value"),
            round(avg(
                when(col("anomaly_detected") == True, 1).otherwise(0)
            ) * 100, 1).alias("anomaly_rate_pct")
        )
    )

    gold_iot_kpi.write.format("delta").mode("overwrite").save(
        os.path.join(GOLD_DIR, "iot_kpi")
    )
    print(f"  ✅ Gold: iot_kpi → {gold_iot_kpi.count()} rows")

    print("[GOLD] Done!")


# ─── MAIN ─────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 55)
    print("  Placoplatre — Medallion Pipeline")
    print("  Bronze → Silver → Gold")
    print("=" * 55)

    spark = create_spark_session()

    bronze_ingest(spark)
    silver_transform(spark)
    gold_aggregate(spark)

    print()
    print("=" * 55)
    print("  Pipeline complete!")
    print("  Bronze : data/bronze/")
    print("  Silver : data/silver/")
    print("  Gold   : data/gold/")
    print("=" * 55)

    spark.stop()