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
)

# Individual jobs for different components
site_ingestion_job = define_asset_job(
    name="site_ingestion",
    selection=AssetSelection.assets(
        energy_site_files_discovered,
        energy_site_data,
        energy_site_validation,
    ),
    description="Process only site data",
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

# Light pipeline (skip heavy PV processing)
light_energy_pipeline_job = define_asset_job(
    name="light_energy_pipeline",
    selection=AssetSelection.assets(
        energy_site_files_discovered,
        energy_system_files_discovered,
        energy_site_data,
        energy_system_data,
        energy_site_validation,
        energy_system_validation,
    ),
    description="Energy pipeline without heavy PV data processing",
)

# Full energy pipeline
full_energy_pipeline_job = define_asset_job(
    name="full_energy_pipeline",
    selection=AssetSelection.assets(
        energy_site_files_discovered,
        energy_system_files_discovered,
        energy_pvdata_files_discovered,
        energy_site_data,
        energy_system_data,
        energy_pvdata,
        energy_site_validation,
        energy_system_validation,
        energy_pvdata_validation,
        energy_pipeline_summary,
    ),
    description="Complete energy data ingestion pipeline",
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

light_pipeline_schedule = ScheduleDefinition(
    job=light_energy_pipeline_job,
    cron_schedule="0 4 * * *",  # Daily at 4 AM
    default_status=DefaultScheduleStatus.STOPPED,
)

full_pipeline_schedule = ScheduleDefinition(
    job=full_energy_pipeline_job,
    cron_schedule="0 5 * * *",  # Daily at 5 AM
    default_status=DefaultScheduleStatus.STOPPED,
)

# Export all assets and jobs
energy_assets = [
    energy_site_files_discovered,
    energy_system_files_discovered,
    energy_pvdata_files_discovered,
    energy_site_data,
    energy_system_data,
    energy_pvdata,
    energy_site_validation,
    energy_system_validation,
    energy_pvdata_validation,
    energy_pipeline_summary,
]

energy_jobs = [
    site_ingestion_job,
    system_ingestion_job,
    pvdata_ingestion_job,
    light_energy_pipeline_job,
    full_energy_pipeline_job,
]

energy_schedules = [
    site_schedule,
    system_schedule,
    pvdata_schedule,
    light_pipeline_schedule,
    full_pipeline_schedule,
]
