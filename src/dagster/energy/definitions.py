from dagster import (
    define_asset_job,
    AssetSelection,
    DefaultScheduleStatus,
    ScheduleDefinition,
)
from .assets import (
    # Discovery assets
    energy_site_files_discovered,
    energy_system_files_discovered,
    energy_pvdata_files_discovered,
    # Processing assets
    energy_site_data,
    energy_system_data,
    energy_pvdata,
    # Validation assets
    energy_site_validation,
    energy_system_validation,
    energy_pvdata_validation,
    # Summary
    energy_pipeline_summary,
    # Asset list
    energy_ingestion_assets,
)


# Individual jobs for different components
site_ingestion_job = define_asset_job(
    name="energy_site_ingestion",
    selection=AssetSelection.assets(
        energy_site_files_discovered,
        energy_site_data,
        energy_site_validation,
    ),
    tags={"job_id": "energy_site_ingestion"},
)

system_ingestion_job = define_asset_job(
    name="system_ingestion",
    selection=AssetSelection.assets(
        energy_system_files_discovered,
        energy_system_data,
        energy_system_validation,
    ),
    description="Process only system data",
)

pvdata_ingestion_job = define_asset_job(
    name="pvdata_ingestion",
    selection=AssetSelection.assets(
        energy_pvdata_files_discovered,
        energy_pvdata,
        energy_pvdata_validation,
    ),
    description="Process only PV data",
)

# Schedules
site_schedule = ScheduleDefinition(
    job=site_ingestion_job,
    cron_schedule="0 1 * * *",  # Daily at 1 AM
    default_status=DefaultScheduleStatus.STOPPED,
)

system_schedule = ScheduleDefinition(
    job=system_ingestion_job,
    cron_schedule="0 2 * * *",  # Daily at 2 AM
    default_status=DefaultScheduleStatus.STOPPED,
)

pvdata_schedule = ScheduleDefinition(
    job=pvdata_ingestion_job,
    cron_schedule="0 3 * * *",  # Daily at 3 AM
    default_status=DefaultScheduleStatus.STOPPED,
)

# Export using the imported asset list
energy_assets = energy_ingestion_assets

energy_jobs = [
    site_ingestion_job,
    system_ingestion_job,
    pvdata_ingestion_job,
]

energy_schedules = [
    site_schedule,
    system_schedule,
    pvdata_schedule,
]
