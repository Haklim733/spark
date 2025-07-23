#!/usr/bin/env python3
"""
Legal Documents Content Raw Ingestion Pipeline (ELT Approach)
Loads raw legal document content files from S3 into legal.docs_raw table
No transformations - pure data loading with enhanced intermediate storage
"""
import time
from pathlib import Path
from typing import Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StringType, LongType
from pyspark.sql.functions import (
    col,
    current_timestamp,
    length,
    lit,
    input_file_name,
    regexp_extract,
)
from src.utils.session import create_spark_session, SparkVersion
from src.utils.logger import Logger, generate_job_id
from src.utils.metrics import Operation, OperationStatus
from src.utils.ingest import (
    insert_partitioned_data,
    calculate_job_metrics,
    process_all_partitions,
    discover_partitions,
    cleanup_intermediate_storage,
    save_partition_to_intermediate_storage,  # NEW: Enhanced storage
)
from src.utils.wap import create_wap_branch_for_batch


def load_raw_content_files(content_df: DataFrame, job_id: str, logger: Logger):
    """Load raw content files without any extraction (pure ELT)"""

    processing_start = time.time()

    # Pure raw loading - no parsing, no business logic extraction
    raw_df = content_df.select(
        input_file_name().alias("source_file_path").cast(StringType()),  # Full S3 path
        col("file_path").cast(StringType()),  # From read_files function
        col("raw_text").cast(StringType()),
        regexp_extract(input_file_name(), r".*/(\d{8})/.*", 1).alias("source_date"),
        lit(job_id).cast(StringType()).alias("job_id"),
        current_timestamp().alias("ingested_at"),
        # Removed updated_at - not needed for raw ELT approach
    )

    # Only filter out completely empty files
    raw_df = raw_df.filter(col("raw_text").isNotNull() & (col("raw_text") != ""))

    record_count = int(raw_df.count())
    processing_time = time.time() - processing_start

    logger.log(
        Operation.DATAFRAME_OPERATION.value,
        OperationStatus.SUCCESS.value,
        {
            "operation": "load_raw_content_files_complete",
            "processing_time_ms": int(processing_time * 1000),
            "records_loaded": record_count,
            "transformation_applied": "none",  # Pure ELT
        },
    )

    return raw_df


def main(
    namespace: str,
    table_name: str,
    file_path_pattern: str,
    app_name: str,
    job_id: str,
    spark_session: Optional[SparkSession] = None,
    limit: Optional[int] = None,
    use_partitioned_processing: bool = True,
    temp_storage_path: Optional[str] = None,
    cleanup_policy: str = "after_success",
    retention_days: int = 7,
    environment: str = "production",
):
    """Main function for raw content ingestion with enhanced intermediate storage"""

    # Use provided Spark session or create a new one
    if spark_session is not None:
        spark = spark_session
        should_stop_spark = False
    else:
        spark = create_spark_session(
            spark_version=SparkVersion.SPARK_CONNECT_3_5,
            app_name=app_name,
            catalog="iceberg",
            additional_configs={"spark.wap.branch": "staging"},
        )
        should_stop_spark = True

    # Environment-based retention policies
    RETENTION_POLICIES = {
        "production": 7,
        "staging": 3,
        "development": 1,
    }

    effective_retention = RETENTION_POLICIES.get(environment, retention_days)

    try:
        job_start_time = time.time()

        with Logger(
            spark=spark,
            app_name=app_name,
            job_id=job_id,
        ) as logger:

            print(f"📄 Starting raw legal documents content ingestion (ELT)...")
            print(f"📁 Source: {file_path_pattern}")
            print(f"🎯 Target: {namespace}.{table_name}")
            print(f"📋 Job ID: {job_id}")
            print(f"🔧 Processing: Raw loading only (no transformations)")
            print(f"⚙️ Partitioned processing: {use_partitioned_processing}")
            print(
                f"🧹 Cleanup policy: {cleanup_policy} (retention: {effective_retention} days)"
            )
            print(f"🌍 Environment: {environment}")

            if use_partitioned_processing:
                if not temp_storage_path:
                    temp_storage_path = f"s3://temp-bucket/legal_content_raw/{job_id}"

                print(f"💾 Temp storage: {temp_storage_path}")

                # STAGE 1: Simple adaptive partitioning (no extraction rules)
                discovery_result = discover_partitions(
                    spark=spark_session,
                    file_path_pattern=file_path_pattern,
                    partition_strategy="adaptive",
                    logger=logger,
                    max_files_per_partition=500,  # Content files might be larger
                    max_size_per_partition_mb=1024,  # 1GB partitions
                )

                if discovery_result["status"] != "success":
                    raise Exception(
                        f"Partition discovery failed: {discovery_result.get('error', 'Unknown error')}"
                    )

                if logger:
                    logger.log(
                        "raw_content_partition_discovery_summary",
                        "info",
                        {
                            "partitions_discovered": discovery_result[
                                "partition_count"
                            ],
                            "strategy_used": discovery_result["strategy_used"],
                            "discovery_time_ms": discovery_result["discovery_time_ms"],
                            "cleanup_policy": cleanup_policy,
                            "retention_days": effective_retention,
                        },
                    )

                # STAGE 2: Process partitions with enhanced intermediate storage
                results = process_all_partitions(
                    spark=spark_session,
                    file_path_pattern=file_path_pattern,
                    processing_func=lambda df: load_raw_content_files(
                        df, job_id, logger
                    ),
                    partitions=discovery_result["partitions"],
                    partition_strategy="adaptive",
                    max_retries=3,
                    fail_fast=True,
                    min_success_rate=1.0,
                    mode="text",  # Read as text files
                    extraction_rules=None,  # No extraction rules needed
                    limit=limit,
                    temp_storage_path=temp_storage_path,
                    cleanup_policy=cleanup_policy,  # NEW: Pass cleanup policy
                    job_id=job_id,  # NEW: Explicit job_id
                    logger=logger,
                )

                # STAGE 3: Insert raw data from intermediate storage
                processing_state = {
                    "status": (
                        "success" if results["successful_partitions"] > 0 else "failed"
                    ),
                    "total_records_processed": sum(
                        result.get("record_count", 0)
                        for result in results["partition_results"].values()
                        if result.get("intermediate_file_path") is not None
                    ),
                    "total_partitions": results["total_partitions"],
                    "intermediate_file_paths": results["intermediate_file_paths"],
                }
                # STAGE 2: Create single WAP branch for entire batch
                wap_branch = create_wap_branch_for_batch(
                    spark=spark,
                    table_name=table_name,
                    namespace=namespace,
                    batch_date=batch_id,
                    logger=logger,
                )

                insert_state = insert_partitioned_data(
                    processing_state=processing_state,
                    table_name=table_name,
                    namespace=namespace,
                    job_id=job_id,
                    logger=logger,
                )

                # STAGE 4: Enhanced cleanup with retention policies
                if insert_state["status"] == "success":
                    cleanup_result = cleanup_intermediate_storage(
                        temp_storage_path=temp_storage_path,
                        job_id=job_id,
                        cleanup_policy=cleanup_policy,
                        retention_days=effective_retention,
                        logger=logger,
                    )

                    if logger:
                        logger.log(
                            "content_job_cleanup_completed",
                            "info",
                            {
                                "cleanup_status": cleanup_result["status"],
                                "cleanup_policy": cleanup_policy,
                                "retention_days": effective_retention,
                                "job_id": job_id,
                            },
                        )

                # Enhanced job metrics
                job_metrics = calculate_job_metrics(
                    insert_results={
                        "total_records": insert_state["total_records_inserted"]
                    },
                    job_start_time=job_start_time,
                    logger=logger,
                    files_count=processing_state["total_partitions"],
                    records_count=processing_state["total_records_processed"],
                    source_system="legal_content_raw",
                    job_type="raw_elt_ingestion",
                )

                job_metrics.update(
                    {
                        "processing_approach": "raw_elt",
                        "transformations_applied": "none",
                        "cleanup_policy": cleanup_policy,
                        "retention_days": effective_retention,
                        "environment": environment,
                        "discovery_result": discovery_result,
                        "processing_result": results,
                        "insert_result": insert_state,
                        "cleanup_result": (
                            cleanup_result if "cleanup_result" in locals() else None
                        ),
                    }
                )

            print(f"✅ Raw legal documents content ingestion completed successfully")
            print(
                f"📊 Job metrics: {job_metrics['job_status']} - {job_metrics.get('records_inserted', 0)} records"
            )
            print(
                f"🔍 Raw files loaded: {job_metrics.get('processing_result', {}).get('successful_partitions', 0)} partitions"
            )
            print(
                f"🧹 Cleanup: {cleanup_result.get('status', 'unknown')} ({cleanup_policy})"
            )

            return job_metrics

    except Exception as e:
        print(f"❌ Error in raw legal documents content ingestion: {e}")
        raise
    finally:
        if should_stop_spark:
            spark.stop()


if __name__ == "__main__":
    app_name = Path(__file__).stem
    job_id = generate_job_id(app_name)

    # Production configuration
    main(
        namespace="legal",
        table_name="docs_content_raw",
        file_path_pattern="s3a://raw/docs/legal/**/**/content/*.txt",
        app_name=app_name,
        job_id=job_id,
        use_partitioned_processing=True,
        temp_storage_path="s3://temp-bucket/legal_content_raw",
        cleanup_policy="after_success",  # NEW: Keep for 7 days then cleanup
        retention_days=7,
        environment="production",  # NEW: Environment-based policies
    )
