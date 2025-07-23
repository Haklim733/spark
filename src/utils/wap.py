import time
from typing import Optional, Dict, Any
from pyspark.sql import SparkSession
from src.utils.logger import Logger


def create_wap_branch_for_batch(
    spark: SparkSession,
    table_name: str,
    namespace: str,
    batch_date: str,
    logger: Optional[Logger] = None,
) -> str:
    """
    Create single WAP branch for entire batch processing
    Uses logical batch date, not job_id for idempotency
    """
    wap_branch = f"staging-{batch_date}"
    full_table_name = f"{namespace}.{table_name}"

    try:
        # Check if branch already exists
        existing_branches = spark.sql(
            f"SELECT * FROM {full_table_name}.refs WHERE type = 'BRANCH'"
        ).collect()
        branch_names = [row.name for row in existing_branches]

        if wap_branch in branch_names:
            if logger:
                logger.log(
                    "wap_branch_already_exists",
                    "info",
                    {
                        "batch_date": batch_date,
                        "wap_branch": wap_branch,
                        "action": "reusing_existing_branch",
                    },
                )
        else:
            # Create new branch
            spark.sql(
                f"ALTER TABLE {full_table_name} CREATE BRANCH {wap_branch} RETAIN 7 DAYS"
            )

            if logger:
                logger.log(
                    "wap_branch_created",
                    "info",
                    {
                        "batch_date": batch_date,
                        "wap_branch": wap_branch,
                        "table": full_table_name,
                        "retention_days": 7,
                    },
                )

        return wap_branch

    except Exception as e:
        if logger:
            logger.log(
                "wap_branch_creation_failed",
                "error",
                {"batch_date": batch_date, "table": full_table_name, "error": str(e)},
            )
        raise


def publish_wap_branch_to_main(
    spark: SparkSession,
    table_name: str,
    namespace: str,
    wap_branch: str,
    logger: Optional[Logger] = None,
) -> Dict[str, Any]:
    """
    Atomic publish: fast-forward main branch to WAP branch
    This makes entire batch available to downstream consumers
    """
    publish_start_time = time.time()

    try:
        full_table_name = f"{namespace}.{table_name}"

        # Fast-forward main branch to WAP branch (atomic operation)
        spark.sql(
            f"CALL {namespace}.system.fast_forward('{table_name}', 'main', '{wap_branch}')"
        )

        publish_time = int((time.time() - publish_start_time) * 1000)

        # Get final record count for verification
        final_count = (
            spark.sql(f"SELECT COUNT(*) as count FROM {full_table_name}")
            .collect()[0]
            .count
        )

        result = {
            "status": "published",
            "wap_branch": wap_branch,
            "final_record_count": final_count,
            "publish_time_ms": publish_time,
        }

        if logger:
            logger.log(
                "batch_published_to_main",
                "info",
                {
                    "wap_branch": wap_branch,
                    "final_record_count": final_count,
                    "publish_time_ms": publish_time,
                    "table": full_table_name,
                },
            )

        return result

    except Exception as e:
        publish_time = int((time.time() - publish_start_time) * 1000)

        if logger:
            logger.log(
                "batch_publish_failed",
                "error",
                {
                    "wap_branch": wap_branch,
                    "error": str(e),
                    "publish_time_ms": publish_time,
                },
            )

        return {
            "status": "failed",
            "wap_branch": wap_branch,
            "error": str(e),
            "publish_time_ms": publish_time,
        }


def cleanup_wap_branch(
    spark: SparkSession,
    table_name: str,
    namespace: str,
    wap_branch: str,
    logger: Optional[Logger] = None,
) -> Dict[str, Any]:
    """
    Clean up WAP branch after successful publish or failed audit
    """
    try:
        full_table_name = f"{namespace}.{table_name}"

        spark.sql(f"ALTER TABLE {full_table_name} DROP BRANCH {wap_branch}")

        if logger:
            logger.log(
                "wap_branch_cleaned_up",
                "info",
                {"wap_branch": wap_branch, "table": full_table_name},
            )

        return {"status": "cleaned_up", "wap_branch": wap_branch}

    except Exception as e:
        if logger:
            logger.log(
                "wap_branch_cleanup_failed",
                "warning",  # Warning, not error - don't fail job for cleanup issues
                {"wap_branch": wap_branch, "error": str(e)},
            )

        return {"status": "cleanup_failed", "wap_branch": wap_branch, "error": str(e)}
