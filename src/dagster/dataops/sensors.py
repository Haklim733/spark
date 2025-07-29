from dagster import sensor, RunRequest, RunsFilter, DagsterRunStatus, get_dagster_logger
from dagster import DefaultSensorStatus
from datetime import datetime, timedelta

# Import the job that this sensor will launch
from .definitions import full_log_monitoring_job
from src.utils.logger import generate_job_id


@sensor(
    name="log_monitoring_sensor",
    description="Monitors completed runs and triggers full log pipeline (discovery + upload) for success and failure",
    default_status=DefaultSensorStatus.RUNNING,
    minimum_interval_seconds=30,
    job=full_log_monitoring_job,  # Specify the target job
)
def log_monitoring_sensor(context):
    logger = get_dagster_logger()

    # Use time-based filtering instead of cursor to avoid timestamp issues
    # Get runs from the last hour to avoid processing old runs
    one_hour_ago = datetime.now() - timedelta(hours=1)

    runs_filter = RunsFilter(
        statuses=[DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE],
        updated_after=one_hour_ago,
    )

    runs = context.instance.get_runs(filters=runs_filter, limit=50)
    run_requests = []

    for run in runs:
        if run.job_name == "spark_log_monitoring_pipeline":
            continue

        app_name = run.job_name
        job_id = generate_job_id(app_name)  # Use the same convention everywhere
        run_status = run.status.value

        # Create a unique run key to prevent duplicates
        run_key = f"log_monitoring_{job_id}_{run_status}"

        run_request = RunRequest(
            run_key=run_key,
            run_config={
                "ops": {
                    "spark_log_files_discovered": {
                        "config": {
                            "app_name": app_name,
                            "job_id": job_id,
                            "run_status": run_status,
                        }
                    },
                    "spark_logs_uploaded_to_iceberg": {
                        "config": {
                            "app_name": app_name,
                            "job_id": job_id,
                            "run_status": run_status,
                        }
                    },
                }
            },
            tags={
                "job_id": job_id,
                "app_name": app_name,
                "run_status": run_status,
            },
        )

        run_requests.append(run_request)
        logger.info(
            f"🚀 Triggering full log pipeline for {run_status} {run.job_name} run {job_id}"
        )

    return run_requests
