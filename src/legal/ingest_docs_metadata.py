#!/usr/bin/env python3
"""
Legal Documents Metadata Raw Ingestion Pipeline (ELT Approach)
Loads raw legal document metadata files from S3 into legal.docs_metadata table
No transformations - pure data loading with memory-aware distributed processing
"""
import time
from pathlib import Path
from typing import Optional
from src.utils.logger import generate_job_id
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StringType
from pyspark.sql.functions import (
    col,
    current_timestamp,
    lit,
    regexp_extract,
    decode,
)
from src.utils.session import create_spark_session, SparkVersion
from src.utils.logger import Logger
from src.utils.metrics import Operation, OperationStatus
from src.utils.ingest import (
    insert_partitioned_data,
    calculate_job_metrics,
    discover_files,
    create_partitions,
    create_partition_metadata,
    create_partition_distribution_dataframe,
    process_partitions_spark_connect_native,
    cleanup_intermediate_storage,
)
from src.utils.wap import create_wap_branch_for_batch


def load_raw_metadata_files(
    metadata_df: DataFrame, job_id: str, logger: Logger
) -> DataFrame:
    """Load raw metadata files without any JSON extraction (pure ELT)"""

    processing_start = time.time()
    # Pure raw loading - no JSON parsing, no business logic
    # Debug: Print DataFrame schema to see what columns are available
    print(f"🔍 DEBUG: DataFrame schema: {metadata_df.schema}")
    print(f"🔍 DEBUG: DataFrame columns: {metadata_df.columns}")
    print(f"🔍 DEBUG: DataFrame count: {metadata_df.count()}")

    # Show a sample of the data to understand the structure
    print("🔍 DEBUG: Sample data:")
    metadata_df.show(5, truncate=False)

    raw_df = metadata_df.select(
        col("path").alias("file_path").cast(StringType()),  # Full S3 path
        decode(col("content"), "UTF-8").alias(
            "content"
        ),  # Properly decode binary to UTF-8 string
        lit(job_id).cast(StringType()).alias("job_id"),
        regexp_extract(
            col("path"), r".*/(\d{8})/.*", 1
        )  # Use path column, not input_file_name()
        .alias("file_date")
        .cast(StringType()),
    )

    # Debug: Show the processed DataFrame with decoded content
    print("🔍 DEBUG: Processed DataFrame with decoded content:")
    raw_df.show(2, truncate=False)

    record_count = int(raw_df.count())
    processing_time = time.time() - processing_start

    logger.log(
        Operation.DATAFRAME_OPERATION.value,
        OperationStatus.SUCCESS.value,
        {
            "operation": "load_raw_metadata_files_complete",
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
    batch_id: str,
    spark_session: Optional[SparkSession],
    limit: Optional[int] = None,
    temp_storage_path: Optional[str] = None,
    worker_memory_mb: int = 700,
    memory_safety_factor: float = 0.6,
    processing_overhead_factor: float = 3.0,
):
    """Main function for raw metadata ingestion with memory-aware distributed processing"""
    job_id = generate_job_id(app_name)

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

    try:
        job_start_time = time.time()

        with Logger(spark=spark_session, app_name=app_name, job_id=job_id) as logger:

            print(
                f"📋 Starting memory-aware legal documents metadata ingestion (ELT)..."
            )
            print(f"📁 Source: {file_path_pattern}")
            print(f"🎯 Target: {namespace}.{table_name}")
            print(f"📋 Job ID: {job_id}")
            print(f"🔧 Processing: Raw loading only (no transformations)")
            f"🧠 Worker memory: {worker_memory_mb}MB (safety factor: {memory_safety_factor})"

            if not temp_storage_path:
                temp_storage_path = "s3a://temp/legal_metadata"

            print(f"💾 Temp storage: {temp_storage_path}")

            # Calculate safe partition memory limit optimized for 4x1GB cluster
            max_partition_memory_mb = int(worker_memory_mb * memory_safety_factor)

            # Optimize for 4 workers - aim for 4x parallelism
            target_partitions_per_worker = (
                2  # 2 partitions per worker for better utilization
            )
            optimal_partition_count = 4 * target_partitions_per_worker

            print(f"📏 Max partition memory: {max_partition_memory_mb}MB")

            # STAGE 1: Discover all files with their sizes
            logger.log(
                "memory_aware_workflow_started",
                "info",
                {
                    "file_path_pattern": file_path_pattern,
                    "worker_memory_mb": worker_memory_mb,
                    "max_partition_memory_mb": max_partition_memory_mb,
                    "job_id": job_id,
                },
            )

            files_with_sizes_df = discover_files(
                spark=spark,
                file_path_pattern=file_path_pattern,
                extraction_rules={
                    "date": r"(\d{8})",
                },
                logger=logger,
            )

            total_files = files_with_sizes_df.count()
            logger.log(
                "file_discovery_completed",
                "info",
                {"total_files_discovered": total_files},
            )

            memory_safe_partitions = create_partitions(
                files_with_sizes_df=files_with_sizes_df,
                max_partition_memory_mb=max_partition_memory_mb,
                processing_overhead_factor=processing_overhead_factor,
                spark=spark,
                logger=logger,
                target_partition_count=optimal_partition_count,  # Guide partitioning for 4 workers
            )

            # STAGE 3: Generate partition metadata
            partition_metadata = create_partition_metadata(
                files_with_sizes_df=files_with_sizes_df,
                memory_safe_partitions=memory_safe_partitions,
                processing_overhead_factor=processing_overhead_factor,
                logger=logger,
            )

            logger.log(
                "memory_aware_partitions_created",
                "info",
                {
                    "total_partitions": len(partition_metadata),
                    "max_partition_memory_mb": max_partition_memory_mb,
                },
            )

            partition_distribution_df = create_partition_distribution_dataframe(
                spark=spark, partition_metadata=partition_metadata, logger=logger
            )

            processing_results_df = process_partitions_spark_connect_native(
                spark=spark,
                partition_distribution_df=partition_distribution_df,
                processing_func=lambda df: load_raw_metadata_files(df, job_id, logger),
                job_id=job_id,
                temp_storage_path=temp_storage_path,
                fail_fast=True,
                mode="json",
                logger=logger,
            )

            total_partitions = processing_results_df.count()
            successful_partitions = processing_results_df.filter(
                col("status") == "success"
            ).count()
            partial_success_partitions = processing_results_df.filter(
                col("status") == "partial_success"
            ).count()
            failed_partitions = processing_results_df.filter(
                col("status") == "failed"
            ).count()

            # Get intermediate file paths for successful partitions with detailed tracking
            successful_results = processing_results_df.filter(
                col("output_path").isNotNull()
            ).collect()
            intermediate_paths = [row.output_path for row in successful_results]

            # Log failed partitions for monitoring
            failed_results = processing_results_df.filter(
                col("status") == "failed"
            ).collect()
            for failed_result in failed_results:
                logger.log(
                    "partition_failure_details",
                    "error",
                    {
                        "partition_id": failed_result.partition_id,
                        "files_attempted": failed_result.files_attempted,
                        "failed_files": failed_result.failed_files,
                        "worker_id": failed_result.worker_id,
                    },
                )

            # Calculate total records processed
            total_records_processed = (
                processing_results_df.agg({"record_count": "sum"}).collect()[0][0] or 0
            )

            processing_state = {
                "status": "success" if successful_partitions > 0 else "failed",
                "total_records_processed": total_records_processed,
                "total_partitions": total_partitions,
                "successful_partitions": successful_partitions,
                "failed_partitions": failed_partitions,
                "intermediate_file_paths": intermediate_paths,
            }

            logger.log(
                "processing_completed",
                "info",
                {
                    "total_partitions": total_partitions,
                    "successful_partitions": successful_partitions,
                    "failed_partitions": failed_partitions,
                    "total_records_processed": total_records_processed,
                    "intermediate_files_created": len(intermediate_paths),
                },
            )

            # STAGE 7: Create WAP branch and insert data
            create_wap_branch_for_batch(
                spark=spark,
                table_name=table_name,
                namespace=namespace,
                batch_date=batch_id,
                logger=logger,
            )

            insert_state = insert_partitioned_data(
                spark=spark,
                temp_storage_path=temp_storage_path,
                table_name=table_name,
                namespace=namespace,
                wap_branch=f"staging_{batch_id}",
                job_id=job_id,
                batch_id=batch_id,
                logger=logger,
            )

            # STAGE 8: Intelligent cleanup based on processing results
            # Only cleanup if insert succeeded AND no failed partitions
            if insert_state["status"] == "written_to_wap" and failed_partitions == 0:
                cleanup_result = cleanup_intermediate_storage(
                    temp_storage_path=temp_storage_path,
                    job_id=job_id,
                    retention_days=7,  # Keep for 7 days
                    logger=logger,
                )
                logger.log("cleanup_completed", "info", cleanup_result)
            else:
                # Preserve data for debugging failed partitions
                failed_storage_path = f"{temp_storage_path}/failed"
                logger.log(
                    "preserving_failed_partition_data",
                    "warning",
                    {
                        "failed_partitions": failed_partitions,
                        "temp_storage_path": temp_storage_path,
                        "failed_storage_path": failed_storage_path,
                        "action": "data_preserved_for_debugging",
                        "retention_note": "Manual cleanup required",
                    },
                )

                # Move failed partition data to separate location for analysis
                if failed_partitions > 0:
                    try:
                        # Create failed data directory structure
                        spark.sql(
                            f"""
                            CREATE OR REPLACE TEMPORARY VIEW failed_partition_data AS
                            SELECT 
                                partition_id,
                                status,
                                files_attempted,
                                failed_files,
                                processing_time_ms,
                                estimated_memory_mb,
                                '{job_id}' as job_id,
                                current_timestamp() as preserved_at
                            FROM (VALUES {','.join([f"('{r.partition_id}', '{r.status}', {r.files_attempted}, '{r.failed_files}', {r.processing_time_ms}, {r.estimated_memory_mb})" for r in failed_results])})
                            AS t(partition_id, status, files_attempted, failed_files, processing_time_ms, estimated_memory_mb)
                        """
                        )

                        # Save failed partition metadata for debugging
                        spark.sql("SELECT * FROM failed_partition_data").write.mode(
                            "overwrite"
                        ).parquet(
                            f"{failed_storage_path}/metadata/job_{job_id}_failed_partitions.parquet"
                        )

                        logger.log(
                            "failed_partition_metadata_saved",
                            "info",
                            {
                                "failed_metadata_path": f"{failed_storage_path}/metadata/job_{job_id}_failed_partitions.parquet",
                                "failed_partitions_count": failed_partitions,
                            },
                        )
                    except Exception as e:
                        logger.log(
                            "failed_partition_metadata_save_error",
                            "warning",
                            {"error": str(e), "job_id": job_id},
                        )

            # Calculate job metrics
            job_metrics = calculate_job_metrics(
                insert_results={
                    "total_records": insert_state.get("records_written", 0)
                },
                job_start_time=job_start_time,
                logger=logger,
                files_count=total_files,
                records_count=total_records_processed,
            )

            job_metrics.update(
                {
                    "processing_approach": "memory_aware_mapinpandas_elt",
                    "transformations_applied": "none",
                    "worker_memory_mb": worker_memory_mb,
                    "max_partition_memory_mb": max_partition_memory_mb,
                    "memory_safety_factor": memory_safety_factor,
                    "processing_overhead_factor": processing_overhead_factor,
                    "total_files_discovered": total_files,
                    "memory_partitions_created": len(partition_metadata),
                    "processing_state": processing_state,
                    "insert_result": insert_state,
                    "cleanup_result": (
                        cleanup_result if "cleanup_result" in locals() else None
                    ),
                }
            )

            print(
                f"✅ Memory-aware legal documents metadata ingestion completed successfully"
            )
            print(
                f"📊 Job metrics: {job_metrics['job_status']} - {insert_state.get('records_written', 0)} records"
            )
            print(
                f"🔍 Files processed: {total_files} files in {len(partition_metadata)} memory-safe partitions"
            )
            print(
                f"⚡ Success rate: {successful_partitions}/{total_partitions} partitions successful"
            )

            return job_metrics

    except Exception as e:
        print(f"❌ Error in memory-aware legal documents metadata ingestion: {e}")
        raise
    finally:
        if should_stop_spark:
            spark.stop()


if __name__ == "__main__":
    app_name = Path(__file__).stem
    batch_id = time.strftime("%Y%m%d")  # Use date format for batch_id

    main(
        namespace="legal",
        table_name="docs_metadata",
        file_path_pattern="s3a://raw/docs/legal/**/**/metadata/*.json",
        app_name=app_name,
        batch_id=batch_id,
        spark_session=None,  # Will create new session
        use_partitioned_processing=True,
        temp_storage_path="s3a://temp-bucket/legal_metadata_raw",
        worker_memory_mb=700,  # Your constraint
        memory_safety_factor=0.6,  # 60% of worker memory for safety
        processing_overhead_factor=3.0,  # Processing uses 3x raw data size
    )
