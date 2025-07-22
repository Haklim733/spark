#!/usr/bin/env python3
"""
Run the legal documents ingestion pipeline using Dagster
"""

from pathlib import Path


from dagster import materialize
from src.dagster_assets import legal_ingestion_assets, LegalDocsConfig


def run_pipeline(limit: int | None = None):
    """Run the complete legal documents ingestion pipeline"""

    config = LegalDocsConfig(
        content_pattern="s3a://raw/docs/legal/**/**/**/*.txt",
        metadata_pattern="s3a://raw/docs/legal/**/**/metadata/*.json",
        namespace="legal",
        content_table="docs",
        metadata_table="docs_metadata",
        limit=limit,
        app_name_prefix="dagster_legal_ingestion",
    )

    print("🚀 Starting legal documents ingestion pipeline...")

    # Materialize all assets
    result = materialize(
        assets=legal_ingestion_assets,
        resources={"config": config},
    )

    if result.success:
        print("✅ Pipeline completed successfully!")
    else:
        print("❌ Pipeline failed!")
        for event in result.events_for_node(""):
            if event.event_type_value == "STEP_FAILURE":
                print(f"Failed step: {event}")

    return result


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="Run legal documents ingestion pipeline"
    )
    parser.add_argument("--limit", type=int, help="Limit number of files to process")

    args = parser.parse_args()

    run_pipeline(limit=args.limit)
