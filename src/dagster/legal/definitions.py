from dagster import (
    define_asset_job,
    AssetSelection,
    DefaultScheduleStatus,
    ScheduleDefinition,
)
from .assets import (
    legal_files_discovered,
    legal_docs_content,
    legal_docs_metadata,
    legal_docs_content_validation,
    legal_docs_metadata_validation,
    legal_pipeline_summary,
)

# Individual jobs for different components
legal_content_job = define_asset_job(
    name="legal_content_only",
    selection=AssetSelection.assets(
        legal_files_discovered,
        legal_docs_content,
        legal_docs_content_validation,
    ),
    description="Process only legal document content",
)

legal_metadata_job = define_asset_job(
    name="legal_metadata_only",
    selection=AssetSelection.assets(
        legal_files_discovered,
        legal_docs_metadata,
        legal_docs_metadata_validation,
    ),
    description="Process only legal document metadata",
)

# Full legal pipeline job
legal_full_job = define_asset_job(
    name="legal_full_pipeline",
    selection=AssetSelection.assets(
        legal_files_discovered,
        legal_docs_content,
        legal_docs_metadata,
        legal_docs_content_validation,
        legal_docs_metadata_validation,
        legal_pipeline_summary,
    ),
    description="Complete legal documents pipeline",
)

# Schedules
legal_content_schedule = ScheduleDefinition(
    job=legal_content_job,
    cron_schedule="0 1 * * *",  # Daily at 1 AM
    default_status=DefaultScheduleStatus.STOPPED,
)

legal_metadata_schedule = ScheduleDefinition(
    job=legal_metadata_job,
    cron_schedule="0 2 * * *",  # Daily at 2 AM
    default_status=DefaultScheduleStatus.STOPPED,
)

legal_full_schedule = ScheduleDefinition(
    job=legal_full_job,
    cron_schedule="0 3 * * *",  # Daily at 3 AM
    default_status=DefaultScheduleStatus.STOPPED,
)

# Export all assets and jobs
legal_assets = [
    legal_files_discovered,
    legal_docs_content,
    legal_docs_metadata,
    legal_docs_content_validation,
    legal_docs_metadata_validation,
    legal_pipeline_summary,
]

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
