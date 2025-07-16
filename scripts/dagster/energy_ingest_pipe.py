#!/usr/bin/env python3
"""
Run the energy data ingestion pipeline using Dagster
"""

from pathlib import Path

from dagster import materialize
from src.dagster.energy.assets import energy_ingestion_assets, EnergyDataConfig


def run_energy_pipeline(limit: int | None = None):
    """Run the complete energy data ingestion pipeline"""

    config = EnergyDataConfig(
        pvdata_pattern="s3a://raw/energy/pvdata/**/*.csv",
        site_pattern="s3a://raw/energy/site/**/*.csv",
        system_pattern="s3a://raw/energy/system/**/*.csv",
        namespace="energy",
        pvdata_table="pvdata",
        site_table="site",
        system_table="system",
        limit=limit,
        app_name_prefix="dagster_energy_ingestion",
    )

    print("⚡ Starting energy data ingestion pipeline...")

    # Materialize all energy assets
    result = materialize(
        assets=energy_ingestion_assets,
        resources={"config": config},
    )

    if result.success:
        print("✅ Energy pipeline completed successfully!")
    else:
        print("❌ Energy pipeline failed!")
        for event in result.events_for_node:
            if event.event_type_value == "STEP_FAILURE":
                print(f"Failed step: {event}")

    return result


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Run energy data ingestion pipeline")
    parser.add_argument("--limit", type=int, help="Limit number of files to process")

    args = parser.parse_args()

    run_energy_pipeline(limit=args.limit)
