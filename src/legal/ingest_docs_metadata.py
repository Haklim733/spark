#!/usr/bin/env python3
"""
Legal Documents Metadata Raw Ingestion Pipeline (ELT Approach)
Loads raw legal document metadata files from S3 into legal.docs_metadata_raw table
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
    input_file_name,
    regexp_extract,
)
from src.utils.session import create_spark_session, SparkVersion
from src.utils.logger import Logger
from src.utils.metrics import Operation, OperationStatus
from src.utils.ingest import (
    insert_partitioned_data,
    calculate_job_metrics,
    discover_files,
    create_memory_aware_partitions,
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
    raw_df = metadata_df.select(
        input_file_name().alias("source_file_path").cast(StringType()),  # Full S3 path
        col("file_path").cast(StringType()),  # From read_files function
        col("raw_text").cast(StringType()),  # Raw JSON content as-is
        lit(job_id).cast(StringType()).alias("job_id"),
        regexp_extract(input_file_name(), r".*/(\d{8})/.*", 1)
        .alias("source_date")
        .cast(StringType()),
        current_timestamp().alias("ingested_at"),
        current_timestamp().alias("updated_at"),
    )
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
                temp_storage_path = f"s3a://temp/legal_metadata_raw/{job_id}"

            print(f"💾 Temp storage: {temp_storage_path}")

            # Calculate safe partition memory limit
            max_partition_memory_mb = int(worker_memory_mb * memory_safety_factor)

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
                    "doc_type": r"\d{8}/([^/]+)/",
                },
                logger=logger,
            )

            total_files = files_with_sizes_df.count()
            logger.log(
                "file_discovery_completed",
                "info",
                {"total_files_discovered": total_files},
            )

            # STAGE 2: Create memory-aware partitions
            memory_safe_partitions = create_memory_aware_partitions(
                files_with_sizes_df=files_with_sizes_df,
                max_partition_memory_mb=max_partition_memory_mb,
                processing_overhead_factor=processing_overhead_factor,
                spark=spark,
                logger=logger,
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

            # STAGE 4: Create distribution DataFrame for mapInPandas
            partition_distribution_df = create_partition_distribution_dataframe(
                spark=spark, partition_metadata=partition_metadata, logger=logger
            )

            # STAGE 5: Process partitions using mapInPandas
            processing_results_df = process_partitions_spark_connect_native(
                spark=spark,
                partition_distribution_df=partition_distribution_df,
                processing_func=lambda df: load_raw_metadata_files(df, job_id, logger),
                job_id=job_id,
                temp_storage_path=temp_storage_path,
                fail_fast=True,
                logger=logger,
            )

            # STAGE 6: Collect results and create processing state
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

            # Get intermediate file paths for successful partitions
            intermediate_paths = [
                row.output_path
                for row in processing_results_df.filter(col("output_path").isNotNull())
                .select("output_path")
                .collect()
            ]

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
                "mapinpandas_processing_completed",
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
                processing_state=processing_state,
                table_name=table_name,
                namespace=namespace,
                wap_branch=batch_id,
                job_id=job_id,
                logger=logger,
            )

            # STAGE 8: Cleanup intermediate storage
            if insert_state["status"] == "success":
                cleanup_result = cleanup_intermediate_storage(
                    temp_storage_path=temp_storage_path,
                    job_id=job_id,
                    retention_days=7,  # Keep for 7 days
                    logger=logger,
                )
                logger.log("cleanup_completed", "info", cleanup_result)

            # Calculate job metrics
            job_metrics = calculate_job_metrics(
                insert_results={
                    "total_records": insert_state["total_records_inserted"]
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
                f"📊 Job metrics: {job_metrics['job_status']} - {job_metrics.get('total_records_inserted', 0)} records"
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
        table_name="docs_metadata_raw",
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
