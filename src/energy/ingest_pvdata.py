#!/usr/bin/env python3
"""
PV Data Processing Pipeline
Processes PV data and inserts into Iceberg pv_data table
"""
import time
from pathlib import Path
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, TimestampType, IntegerType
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
    """Simplified main function - let Spark handle adaptive partitioning"""
    app_name = f"pv_data_ingest_{int(time.time())}"

    if spark_session is not None:
        spark = spark_session
        should_stop_spark = False
    else:
        spark = create_spark_session(
            spark_version=SparkVersion.SPARK_CONNECT_3_5,
            app_name=app_name,
            catalog="iceberg",
        )
        should_stop_spark = True

    try:
        job_id = generate_job_id()
        job_start_time = time.time()

        with Logger(spark=spark, app_name=app_name) as logger:

            print(f"☀️ Starting PV data processing...")
            print(f"📁 Source: {file_path_pattern}")
            print(f"🎯 Target: {namespace}.{table_name}")
            print(f"📋 Job ID: {job_id}")

            try:
                check_table_exists(spark, namespace, table_name, logger)

                extraction_rules = {
                    "system_id": r"system_id=(\d+)",
                    "year": r"year=(\d+)",
                    "month": r"month=(\d+)",
                    "day": r"day=(\d+)",
                }

                # Just read the files - let Spark's AQE handle partitioning
                print("📋 Reading PV data files...")
                files_df = read_files(
                    spark=spark,
                    file_paths=file_path_pattern,
                    extraction_rules=extraction_rules,
                    logger=logger,
                    limit=limit,
                )

                # Cache and process normally
                files_df = files_df.cache()
                file_count = files_df.select("file_path").distinct().count()
                print(f"✅ Found {file_count} unique files")

                # Add distributed processing columns
                files_df = _safe_add_distributed_columns(files_df)

                processed_df = safe_cast_columns(
                    df=files_df,
                    columns=[
                        "system_id",
                        "year",
                        "month",
                        "day",
                    ],
                    col_type=IntegerType,
                    logger=logger,
                )
                processed_df = safe_cast_columns(
                    df=processed_df,
                    columns=[
                        "value",
                    ],
                    col_type=DoubleType,
                    logger=logger,
                )
                processed_df = safe_cast_columns(
                    df=processed_df,
                    columns=[
                        "measured_on",
                        "utc_measured_on",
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

                print(processed_df.printSchema())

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
                    files_count=file_count,  # Number of files
                    records_count=files_df.count(),  # Number of records in those files
                )

                print(f"✅ PV data processing completed successfully")
                print(
                    f"📊 Job metrics: {job_metrics['job_status']} - {job_metrics['records_inserted']} records"
                )

                # Return job metrics for potential Dagster asset dependency
                return job_metrics

            except Exception as e:
                logger.log(
                    Operation.FILE_READ.value,
                    OperationStatus.ERROR.value,
                    {
                        "error_code": ErrorCode.PROCESSING_ERROR.value,
                        "context": "pv_data_processing",
                        "error_message": str(e),
                    },
                )
                raise

    except Exception as e:
        print(f"❌ Error in PV data processing: {e}")
        raise
    finally:
        if should_stop_spark:
            spark.stop()


if __name__ == "__main__":
    app_name = Path(__file__).stem
    job_id = generate_job_id(app_name)
    main(
        namespace="energy",
        table_name="pv_data",
        file_path_pattern="s3a://raw/pvdata/",
        app_name=app_name,
        job_id=job_id,
    )
