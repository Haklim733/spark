#!/usr/bin/env python3
"""
System Data Processing Pipeline
Processes system reference data and inserts into Iceberg system table
"""
import time
from pathlib import Path
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, TimestampType
from pyspark.sql.functions import lit, current_timestamp
from src.utils.session import create_spark_session, SparkVersion
from src.utils.logger import Logger
from src.utils.metrics import ErrorCode, Operation, OperationStatus
from src.utils.ingest import (
    InsertMode,
    calculate_job_metrics,
    check_table_exists,
    generate_job_id,
    insert_records,
    count_files,
    read_files,
    safe_cast_columns,
    _safe_add_distributed_columns,
)


def main(
    namespace: str,
    table_name: str,
    file_path_pattern: str,
    app_name: str,
    job_id: str,
    limit: Optional[int] = None,
    spark_session: Optional[SparkSession] = None,
):
    """Main function to process system data"""
    app_name = Path(__file__).stem
    # Use provided Spark session or create a new one
    if spark_session is not None:
        spark = spark_session
        should_stop_spark = False  # Don't stop session we didn't create
    else:
        spark = create_spark_session(
            spark_version=SparkVersion.SPARK_CONNECT_3_5,
            app_name=app_name,
            catalog="iceberg",
        )
        should_stop_spark = True  # Stop session we created

    try:
        job_id = generate_job_id()
        job_start_time = time.time()

        with Logger(
            spark=spark,
            app_name=app_name,
        ) as logger:

            print(f"⚙️ Starting system data processing...")
            print(f"📁 Source: s3://raw/system")
            print(f"🎯 Target: energy.pv_system")
            print(f"📋 Job ID: {job_id}")

            try:
                print("📋 Loading system data files...")
                file_count = count_files(spark, file_path_pattern, logger, limit)

                print(f"✅ Found {file_count} system records")

                check_table_exists(spark, namespace, table_name, logger)
                files_df = read_files(
                    spark, file_paths=file_path_pattern, logger=logger
                )

                # Add distributed processing columns
                files_df = _safe_add_distributed_columns(files_df)

                processed_df = safe_cast_columns(
                    df=files_df,
                    columns=[
                        "area",
                        "power",
                    ],
                    col_type=DoubleType,
                    logger=logger,
                )

                processed_df = safe_cast_columns(
                    df=processed_df,
                    columns=[
                        "ended_on",
                        "started_on",
                    ],
                    col_type=TimestampType,
                    logger=logger,
                )

                # Add required columns
                processed_df = processed_df.withColumn("job_id", lit(job_id))
                processed_df = processed_df.withColumn("loaded_at", current_timestamp())
                processed_df = processed_df.withColumn(
                    "updated_at", current_timestamp()
                )

                insert_results = insert_records(
                    namespace=namespace,
                    table_name=table_name,
                    data=processed_df,
                    logger=logger,
                    mode=InsertMode.OVERWRITE,
                )

                job_metrics = calculate_job_metrics(
                    insert_results=insert_results,
                    job_start_time=job_start_time,
                    logger=logger,
                    files_count=file_count,  # Number of system files
                    records_count=files_df.count(),  # Number of records in those files
                )

                print(f"✅ System data processing completed successfully")
                print(
                    f" Job metrics: {job_metrics['job_status']} - {job_metrics['records_inserted']} records"
                )

                # Return job metrics for potential Dagster asset dependency
                return job_metrics

            except FileNotFoundError as e:
                logger.log(
                    Operation.FILE_READ.value,
                    OperationStatus.FAILURE.value,
                    {
                        "error_code": ErrorCode.FILE_NOT_FOUND.value,
                        "source_path": file_path_pattern,
                    },
                )
                raise
            except PermissionError as e:
                logger.log(
                    Operation.FILE_READ.value,
                    OperationStatus.FAILURE.value,
                    {
                        "error_code": ErrorCode.PERMISSION_DENIED.value,
                        "source_path": file_path_pattern,
                    },
                )
                raise
            except Exception as e:
                logger.log(
                    Operation.FILE_READ.value,
                    OperationStatus.ERROR.value,
                    {
                        "error_code": ErrorCode.PROCESSING_ERROR.value,
                        "context": "system_data_processing",
                    },
                )
                raise

    except Exception as e:
        print(f"❌ Error in system data processing: {e}")
        raise
    finally:
        if should_stop_spark:
            spark.stop()


if __name__ == "__main__":
    app_name = Path(__file__).stem
    job_id = generate_job_id(app_name)
    main(
        namespace="energy",
        table_name="pv_system",
        file_path_pattern="s3a://raw/system/*.parquet",
        app_name=app_name,
        job_id=job_id,
    )
