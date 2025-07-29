#!/usr/bin/env python3
"""
Dagster Definitions for Legal Documents Pipeline
Uses generic pipeline assets with proper job and schedule definitions
"""

from dagster import (
    define_asset_job,
    AssetSelection,
    DefaultScheduleStatus,
    ScheduleDefinition,
)
from src.dagster.hooks import failure_slack_hook
from .assets import (
    legal_ingestion_assets,
    legal_docs_content_files,
    legal_docs_content_processed,
    legal_docs_content_validation,
    legal_docs_content_summary,
    legal_docs_metadata_files,
    legal_docs_metadata_processed,
    legal_docs_metadata_validation,
    legal_docs_metadata_summary,
)

# Individual jobs for different components
legal_content_job = define_asset_job(
    name="legal_content_pipeline",
    selection=AssetSelection.assets(
        legal_docs_content_files,
        legal_docs_content_processed,
        legal_docs_content_validation,
        legal_docs_content_summary,
    ),
    hooks={failure_slack_hook},
    tags={"pipeline_type": "legal_content", "memory_aware": "true"},
    description="Legal content documents processing pipeline"
)

legal_metadata_job = define_asset_job(
    name="legal_metadata_pipeline",
    selection=AssetSelection.assets(
        legal_docs_metadata_files,
        legal_docs_metadata_processed,
        legal_docs_metadata_validation,
        legal_docs_metadata_summary,
    ),
    hooks={failure_slack_hook},
    tags={"pipeline_type": "legal_metadata", "memory_aware": "true"},
    description="Legal metadata documents processing pipeline"
)

# Full legal pipeline job
legal_full_job = define_asset_job(
    name="legal_full_pipeline",
    selection=AssetSelection.assets(*legal_ingestion_assets),
    hooks={failure_slack_hook},
    tags={"pipeline_type": "legal_full", "memory_aware": "true"},
    description="Complete legal documents ingestion pipeline with memory-aware processing"
)

# Schedules
legal_content_schedule = ScheduleDefinition(
    job=legal_content_job,
    cron_schedule="0 1 * * *",  # Daily at 1 AM
    default_status=DefaultScheduleStatus.STOPPED,
    tags={"team": "data-engineering", "pipeline": "legal"}
)

legal_metadata_schedule = ScheduleDefinition(
    job=legal_metadata_job,
    cron_schedule="0 2 * * *",  # Daily at 2 AM
    default_status=DefaultScheduleStatus.STOPPED,
    tags={"team": "data-engineering", "pipeline": "legal"}
)

legal_full_schedule = ScheduleDefinition(
    job=legal_full_job,
    cron_schedule="0 3 * * *",  # Daily at 3 AM
    default_status=DefaultScheduleStatus.STOPPED,
    tags={"team": "data-engineering", "pipeline": "legal"}
)

# Export everything
legal_assets = legal_ingestion_assets

legal_jobs = [
    legal_content_job,
    legal_metadata_job,
    legal_full_job,
]

legal_schedules = [
    legal_content_schedule,
    legal_metadata_schedule,
    legal_full_schedule,
]