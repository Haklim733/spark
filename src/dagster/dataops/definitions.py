from dagster import (
    define_asset_job,
    AssetSelection,
    DefaultScheduleStatus,
    ScheduleDefinition,
)
from .assets import (
    spark_log_files_discovered,
    spark_logs_uploaded_to_iceberg,
    dataops_assets,
)

# Individual jobs for different stages
log_discovery_job = define_asset_job(
    name="spark_log_discovery",
    selection=AssetSelection.assets(
        spark_log_files_discovered,
    ),
    description="Discover and validate available Spark log files",
)

log_upload_job = define_asset_job(
    name="spark_log_upload",
    selection=AssetSelection.assets(
        spark_log_files_discovered,
        spark_logs_uploaded_to_iceberg,
    ),
    description="Upload parsed Spark logs to Iceberg table",
)

# Full log monitoring pipeline (now just the core pipeline)
full_log_monitoring_job = define_asset_job(
    name="spark_log_monitoring_pipeline",
    selection=AssetSelection.assets(
        spark_log_files_discovered,
        spark_logs_uploaded_to_iceberg,
    ),
    description="Complete Spark log monitoring and upload pipeline (analysis via SQLMesh)",
)

# Schedules for automated log monitoring
log_discovery_schedule = ScheduleDefinition(
    job=log_discovery_job,
    cron_schedule="0 */6 * * *",  # Every 6 hours
    default_status=DefaultScheduleStatus.STOPPED,
)

log_upload_schedule = ScheduleDefinition(
    job=log_upload_job,
    cron_schedule="0 */4 * * *",  # Every 4 hours
    default_status=DefaultScheduleStatus.STOPPED,
)

full_monitoring_schedule = ScheduleDefinition(
    job=full_log_monitoring_job,
    cron_schedule="0 8,20 * * *",  # Twice daily at 8 AM and 8 PM
    default_status=DefaultScheduleStatus.STOPPED,
)

dataops_assets = dataops_assets

dataops_jobs = [
    log_discovery_job,
    log_upload_job,
    full_log_monitoring_job,
]

dataops_schedules = [
    log_discovery_schedule,
    log_upload_schedule,
    full_monitoring_schedule,
]
