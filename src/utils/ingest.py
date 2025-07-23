from datetime import datetime, timedelta
from enum import Enum
import time
import uuid
from typing import Any, Optional, Dict, List

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col,
    input_file_name,
    regexp_extract,
    when,
    trim,
    spark_partition_id,
    monotonically_increasing_id,
    lit,
    StringType,
    current_timestamp,
    count,
    avg,
    stddev,
    max as spark_max,
    min as spark_min,
    concat_ws,
    expr,
    coalesce,
    sum,
    udf,
)
from pyspark.sql.types import (
    BooleanType,
    StructType,
    StructField,
    StringType,
    IntegerType,
    TimestampType,
    DoubleType,
    LongType,
)
from src.utils.logger import Logger
from src.utils.metrics import (
    Operation,
    OperationMetric,
    OperationStatus,
    ErrorCode,
)


class InsertMode(Enum):
    """Insert mode types"""

    # Data operations
    OVERWRITE = "overwrite"
    APPEND = "append"
    MERGE = "merge"


def _safe_add_partition_info(df: DataFrame, logger: Optional[Logger] = None):
    """Safely add partition info for Spark Connect compatibility"""
    try:
        # Try to add partition information for debugging
        df_with_partition = df.withColumn("spark_partition_id", spark_partition_id())
        partition_stats = (
            df_with_partition.groupBy("spark_partition_id")
            .count()
            .withColumnRenamed("count", "record_count")  # Rename to avoid confusion
            .collect()
        )

        return [
            {
                "partition_id": row.spark_partition_id,
                "record_count": row.record_count,  # Now uses the renamed column
            }
            for row in partition_stats
        ]
    except Exception as e:
        if logger:
            print(
                f"Warning: Could not add partition info (Spark Connect limitation): {e}"
            )
        # Return empty list if partition functions not available
        return []


def _safe_add_distributed_columns(df: DataFrame):
    """Safely add distributed processing columns for Spark Connect compatibility"""
    try:
        # Try to add distributed processing columns
        return df.withColumn("spark_partition_id", spark_partition_id()).withColumn(
            "task_execution_id", monotonically_increasing_id()
        )
    except Exception:
        # Fallback: add literal values if functions not available
        return df.withColumn("spark_partition_id", lit(-1)).withColumn(
            "task_execution_id", lit(-1)
        )


def read_files(
    spark: SparkSession,
    file_paths: str,
    mode: str = "parquet",
    extraction_rules: dict[str, str] = {},
    logger: Optional[Logger] = None,
    limit: Optional[int] = None,
) -> DataFrame:
    """Read files and extract metadata in single operation - one row per file"""

    # Start timing if logger provided
    if logger:
        logger.start_operation("file_io", "read_files")

    try:
        # Handle different modes appropriately
        if mode == "text":
            data_df = spark.read.format("binaryFile").load(file_paths)

            if limit:
                print(f"📋 Limiting to {limit} files")
                data_df = data_df.limit(limit)

            data_df = (
                data_df.withColumn("raw_text", col("content").cast(StringType()))
                .drop("content")
                .withColumnRenamed("path", "file_path")
            )

        elif mode == "json":
            data_df = spark.read.json(file_paths).withColumn(
                "file_path", input_file_name()
            )

            if limit:
                print(f"📋 Limiting to {limit} files")
                data_df = data_df.limit(limit)

        else:  # parquet and other formats
            data_df = (
                spark.read.format(mode)
                .load(file_paths)
                .withColumn("file_path", input_file_name())
            )
            if limit:
                print(f"📋 Limiting to {limit} files")
                data_df = data_df.limit(limit)

        if extraction_rules:

            for field_name, pattern in extraction_rules.items():
                data_df = data_df.withColumn(
                    field_name, regexp_extract(col("file_path"), pattern, 1)
                )

        # Only log row_count if you already have it from business logic
        if logger:
            logger.log(
                "read_files",
                "success",
                {
                    "rows_read": "not_computed",
                    "file_pattern": file_paths,
                    "mode": mode,
                    "limit_applied": limit,
                    "extraction_rules": (
                        list(extraction_rules.keys()) if extraction_rules else []
                    ),
                },
            )
            logger.end_operation(
                "read_files",
                {"rows_read": "not_computed", "file_pattern": file_paths, "mode": mode},
            )

        return data_df

    except Exception as e:
        if logger:
            logger.log(
                "read_files",
                "error",
                {"file_pattern": file_paths, "mode": mode, "error": str(e)},
            )
            logger.end_operation("read_files", {"error": str(e), "failed": True})
        raise


def safe_cast_columns(
    df: DataFrame,
    columns: list[str],
    col_type: Any,
    logger: Optional[Logger] = None,
):
    """Lazy transformation: safely cast string columns to double"""
    expressions = []

    for col_name in df.columns:
        if col_name in columns:
            expressions.append(
                when(
                    trim(col(col_name)).rlike(r"^-?\d+\.?\d*$"),
                    col(col_name).cast(col_type()),
                )
                .otherwise(None)
                .alias(col_name)
            )
        else:
            expressions.append(col(col_name))

    if logger:
        # Safely get partition distribution for debugging
        partition_distribution = _safe_add_partition_info(df, logger)

        logger.log(
            Operation.DATAFRAME_OPERATION.value,
            OperationStatus.SUCCESS.value,
            {
                "columns_cast": columns,
                "target_type": str(col_type()),
                "partition_distribution": partition_distribution,
            },
        )

    return df.select(*expressions)  # lazy


def insert_records(
    namespace: str,
    table_name: str,
    data: DataFrame,
    logger: Logger,
    mode: InsertMode = InsertMode.OVERWRITE,
) -> dict[str, Any]:
    """Insert processed data with distributed processing"""

    insertion_start = time.time()

    print(f"Inserting records into {namespace}.{table_name}")

    try:

        print(f"📝 Inserting records into {namespace}.{table_name}")

        # Single distributed insert operation
        if mode == InsertMode.OVERWRITE:
            data.writeTo(f"{namespace}.{table_name}").option(
                "write.wap.id", logger.job_id
            ).overwritePartitions()
        elif mode == InsertMode.APPEND:
            data.writeTo(f"{namespace}.{table_name}").append()
        elif mode == InsertMode.MERGE:
            raise NotImplementedError("Merge mode not implemented: use merge function")

        insertion_time = time.time() - insertion_start
        records_processed = int(data.count())

        # Safely get partition distribution for debugging
        partition_distribution = _safe_add_partition_info(data, logger)

        # Log successful insertion
        logger.log(
            Operation.TABLE_INSERT.value,
            OperationStatus.SUCCESS.value,
            {
                OperationMetric.RECORDS_PROCESSED.value: records_processed,
                OperationMetric.EXECUTION_TIME_MS.value: int(insertion_time * 1000),
                "table_name": table_name,
                "insert_mode": mode.value,
                "partition_distribution": partition_distribution,
            },
        )

        return {
            "successful_inserts": records_processed,
            "failed_inserts": 0,
            "error_codes": {},
            "total_records": records_processed,
            "insertion_time_ms": int(insertion_time * 1000),
        }

    except Exception as e:
        insertion_time = time.time() - insertion_start

        # Try to get partition info even in error case for debugging
        partition_distribution = _safe_add_partition_info(data, logger)

        logger.log(
            Operation.TABLE_INSERT.value,
            OperationStatus.ERROR.value,
            {
                "error_code": ErrorCode.INSERTION_ERROR.value,
                "table_name": table_name,
                OperationMetric.EXECUTION_TIME_MS.value: int(insertion_time * 1000),
                "error_message": str(e),
                "insert_mode": mode.value,
                "partition_distribution": partition_distribution,
            },
        )

        return {
            "successful_inserts": 0,
            "failed_inserts": 0,
            "error_codes": {"E033": 1},  # INSERTION_ERROR
            "total_records": 0,
            "insertion_time_ms": int(insertion_time * 1000),
        }


def check_table_exists(
    spark: SparkSession, namespace: str, table_name: str, logger: Logger
) -> None:
    """Check if a table exists in the specified namespace"""
    full_table_name = f"{namespace}.{table_name}"

    try:
        print(f"📋 Checking table existence: {full_table_name}")

        tables = spark.sql(f"SHOW TABLES IN {namespace}")
        table_list = [row.tableName for row in tables.collect()]

        # Get distributed context for debugging
        try:
            spark_context = spark.sparkContext
            distributed_context = {
                "spark_app_id": spark_context.applicationId,
                "default_parallelism": spark_context.defaultParallelism,
            }
        except:
            distributed_context = {}

        if table_name in table_list:
            print(f"✅ Table exists: {full_table_name}")
            logger.log(
                Operation.TABLE_EXISTS_CHECK.value,
                OperationStatus.SUCCESS.value,
                {"table": full_table_name, "exists": True, **distributed_context},
            )
        else:
            print(f"❌ Table does not exist: {full_table_name}")
            logger.log(
                Operation.TABLE_EXISTS_CHECK.value,
                OperationStatus.ERROR.value,
                {
                    "table": full_table_name,
                    "exists": False,
                    "available_tables": table_list,
                    **distributed_context,
                },
            )

    except Exception as e:
        print(f"❌ Error checking table existence for {full_table_name}: {e}")
        logger.log(
            Operation.TABLE_EXISTS_CHECK.value,
            OperationStatus.ERROR.value,
            {
                "error_code": ErrorCode.TABLE_NOT_EXISTS.value,
                "error_message": str(e),
            },
        )
        raise e


def load_validation(
    spark: SparkSession,
    namespace: str,
    table_name: str,
    count: int,
    logger: Logger,
) -> bool:
    """Validate table existence and get basic stats"""

    try:
        count_result = spark.sql(
            f"SELECT COUNT(*) as total_count FROM {namespace}.{table_name}"
        )
        total_count = count_result.take(1)[0]["total_count"]
        print(f"📊 Total records: {total_count:,}")

        assert total_count == count, "Total count does not match"

        # Get distributed context for debugging
        try:
            spark_context = spark.sparkContext
            distributed_context = {
                "spark_app_id": spark_context.applicationId,
                "default_parallelism": spark_context.defaultParallelism,
            }
        except:
            distributed_context = {}

        logger.log(
            Operation.TABLE_VALIDATION.value,
            OperationStatus.SUCCESS.value,
            {
                "table": f"{namespace}.{table_name}",
                OperationMetric.ACTUAL_COUNT.value: total_count,
                OperationMetric.EXPECTED_COUNT.value: count,
                **distributed_context,
            },
        )
        return True

    except Exception as e:
        # Get distributed context for error case too
        try:
            spark_context = spark.sparkContext
            distributed_context = {
                "spark_app_id": spark_context.applicationId,
                "default_parallelism": spark_context.defaultParallelism,
            }
        except:
            distributed_context = {}

        logger.log(
            Operation.TABLE_VALIDATION.value,
            OperationStatus.ERROR.value,
            {
                "error_code": ErrorCode.LOAD_COUNT_MISMATCH.value,
                "error_message": str(e),
                **distributed_context,
            },
        )
        return False


def merge(
    spark: SparkSession, source_df: DataFrame, table_name: str, key_ids: list[str]
) -> bool:
    """Optimized merge without debug operations"""
    temp_view = "temp_merge_view"
    source_df.createOrReplaceTempView(temp_view)

    columns = source_df.columns
    update_columns = [col for col in columns if col != "document_id"]

    set_clause = ",\n  ".join([f"t.{col} = s.{col}" for col in update_columns])
    insert_cols = ", ".join([f"{col}" for col in columns])
    insert_vals = ", ".join([f"s.{col}" for col in columns])
    on_clause_primary = " ON ".join([f"t.{col} = s.{col}" for col in key_ids[0]])
    on_clause_additional = " AND ".join([f"t.{col} = s.{col}" for col in key_ids[1:]])
    on_clause = (
        f"{on_clause_primary} {on_clause_additional}"
        if len(key_ids) > 1
        else on_clause_primary
    )

    merge_sql = f"""
    MERGE INTO {table_name} t
    USING {temp_view} s
    {on_clause}
    WHEN MATCHED THEN UPDATE SET
      {set_clause}
    WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
    """

    spark.sql(merge_sql)
    return True


def calculate_job_metrics(
    insert_results: Dict[str, Any],
    job_start_time: float,
    logger: Optional[Logger] = None,
    files_count: int = 0,
    records_count: int = 0,  # Add this parameter
    source_system: str = "unknown",
    job_type: str = "data_processing",
) -> Dict[str, Any]:
    """
    Calculate comprehensive job-level metrics for business reporting and observability
    Designed as separate Dagster task for job completion tracking

    Args:
        insert_results: Results from insert_records operation
        job_start_time: When the entire job started
        observability_logger: Logger for metrics collection
        files_count: Total files discovered in source
        source_system: Source system identifier
        job_type: Type of job being executed

    Returns:
        Dictionary with comprehensive job metrics for business reporting
    """

    job_end_time = time.time()
    total_job_duration = job_end_time - job_start_time

    # Extract core metrics from insert results
    records_inserted = insert_results.get("total_records", 0)
    records_failed = insert_results.get("failed_inserts", 0)
    records_processed = records_inserted + records_failed

    # Determine job status
    if records_failed == 0 and records_inserted > 0:
        job_status = OperationStatus.SUCCESS.value
    elif records_inserted > 0 and records_failed > 0:
        job_status = OperationStatus.PARTIAL_SUCCESS.value
    elif records_failed > 0:
        job_status = OperationStatus.FAILURE.value
    else:
        job_status = OperationStatus.ERROR.value

    # Build comprehensive job metrics
    job_metrics = {
        # Job identification
        "job_id": logger.job_id if logger else "unknown",
        "source": source_system,
        "job_type": job_type,
        "job_status": job_status,
        # Timing metrics
        "job_start": datetime.fromtimestamp(job_start_time).isoformat(),
        "job_end": datetime.fromtimestamp(job_end_time).isoformat(),
        "execution_time_ms": int(total_job_duration * 1000),
        # Core business metrics
        "files_discovered": files_count,
        "files_processed": files_count,  # Assuming all discovered files were processed
        "records_discovered": records_count,  # Add this
        "records_processed": records_processed,
        "records_inserted": records_inserted,
        "records_failed": records_failed,
        "records_missing": max(0, files_count - records_processed),
        # Calculated KPIs
        "average_processing_time_per_file_ms": (
            int((total_job_duration * 1000) / files_count) if files_count > 0 else 0
        ),
        # Data quality metrics
        "completeness_ratio": (
            round(records_processed / files_count, 4) if files_count > 0 else 1.0
        ),
        # Operational metrics
        "error_count": records_failed,
        "bytes_transferred": insert_results.get("total_size_bytes", 0),
        # Metadata
        "created_by": "spark_pipeline",
        "created_at": datetime.utcnow().isoformat(),
    }

    # Log job completion metrics
    if logger:
        logger.log(
            Operation.JOB_COMPLETE.value,
            OperationStatus.SUCCESS.value,
            {
                "execution_time_ms": job_metrics["execution_time_ms"],
                "job_status": job_status,
            },
        )

    return job_metrics


def discover_partitions_date_based(
    spark: SparkSession,
    file_path_pattern: str,
    extraction_rules: dict[str, str] = None,  # NEW: flexible extraction rules
    partition_dimensions: List[str] = None,  # NEW: which dimensions to partition by
    partition_granularity: str = "daily",  # NEW: date granularity
    logger: Optional[Logger] = None,
) -> List[str]:
    """
    Enhanced date-based partitioning with extraction rules and flexible dimensions

    Args:
        extraction_rules: Dict of field_name -> regex_pattern
        partition_dimensions: List of fields to include in partition key
        partition_granularity: 'daily', 'monthly', 'yearly' for date grouping

    Example for path '20250721/contract/content/uuid.txt':
        extraction_rules = {
            'date': r'(\d{8})',
            'doc_type': r'\d{8}/([^/]+)/',
            'content_type': r'\d{8}/[^/]+/([^/]+)/'
        }
        partition_dimensions = ['date', 'doc_type']  # Creates: date_20250721_contract
    """
    try:
        # Default extraction rules for legal docs pattern
        if extraction_rules is None:
            extraction_rules = {
                "date": r"(\d{8})",  # Extract YYYYMMDD
                "doc_type": r"\d{8}/([^/]+)/",  # Extract document type
                "content_type": r"\d{8}/[^/]+/([^/]+)/",  # Extract content type
            }

        # Default partition dimensions
        if partition_dimensions is None:
            partition_dimensions = ["date"]  # Just date by default

        if logger:
            logger.log(
                "partition_discovery_started",
                "info",
                {
                    "extraction_rules": list(extraction_rules.keys()),
                    "partition_dimensions": partition_dimensions,
                    "granularity": partition_granularity,
                },
            )

        # Get all files matching pattern
        files_df = spark.read.format("binaryFile").load(file_path_pattern)

        # Extract multiple dimensions from file paths
        partitions_df = files_df.select(input_file_name().alias("file_path"))

        # Apply each extraction rule
        for field_name, pattern in extraction_rules.items():
            partitions_df = partitions_df.withColumn(
                field_name, regexp_extract(col("file_path"), pattern, 1)
            )

        # Transform date based on granularity
        if "date" in extraction_rules and "date" in partition_dimensions:
            if partition_granularity == "monthly":
                # Convert YYYYMMDD -> YYYYMM
                partitions_df = partitions_df.withColumn(
                    "date", regexp_extract(col("date"), r"(\d{6})\d{2}", 1)
                )
            elif partition_granularity == "yearly":
                # Convert YYYYMMDD -> YYYY
                partitions_df = partitions_df.withColumn(
                    "date", regexp_extract(col("date"), r"(\d{4})\d{4}", 1)
                )
            # daily granularity keeps YYYYMMDD as-is

        # Filter out rows where any partition dimension is empty
        for dimension in partition_dimensions:
            partitions_df = partitions_df.filter(col(dimension) != "")

        # Create composite partition keys
        if len(partition_dimensions) == 1:
            # Single dimension: just use the field value
            partition_key_col = col(partition_dimensions[0])
        else:
            # Multiple dimensions: concatenate with separator
            partition_key_col = concat_ws(
                "_", *[col(dim) for dim in partition_dimensions]
            )

        partitions_df = (
            partitions_df.withColumn("partition_id", partition_key_col)
            .select("partition_id")
            .distinct()
        )

        partitions = [row.partition_id for row in partitions_df.collect()]

        if logger:
            logger.log(
                "partitions_discovered",
                "info",
                {
                    "partitions": partitions[:20],  # Log first 20 for readability
                    "count": len(partitions),
                    "dimensions_used": partition_dimensions,
                    "sample_partition_format": partitions[0] if partitions else "none",
                },
            )

        return partitions

    except Exception as e:
        if logger:
            logger.log("partition_discovery_failed", "error", {"error": str(e)})
        # Fallback: treat entire dataset as single partition
        return ["all"]


def discover_partitions_rule_based(
    spark: SparkSession,
    file_path_pattern: str,
    extraction_rules: dict[str, str],
    partition_strategy_config: dict,
    logger: Optional[Logger] = None,
) -> List[str]:
    """
    NEW: Generic rule-based partitioning for complex business logic

    Example config for legal docs:
    {
        'primary_dimension': 'date',
        'secondary_dimensions': ['doc_type', 'content_type'],
        'partition_format': 'hierarchical',  # or 'flat'
        'max_partitions': 100,
        'min_files_per_partition': 5
    }
    """
    try:
        if logger:
            logger.log(
                "rule_based_partition_discovery_started",
                "info",
                {
                    "extraction_rules": list(extraction_rules.keys()),
                    "strategy_config": partition_strategy_config,
                },
            )

        # Get all files and extract dimensions
        files_df = spark.read.format("binaryFile").load(file_path_pattern)
        files_with_dims = files_df.select(input_file_name().alias("file_path"))

        # Apply extraction rules
        for field_name, pattern in extraction_rules.items():
            files_with_dims = files_with_dims.withColumn(
                field_name, regexp_extract(col("file_path"), pattern, 1)
            )

        # Business logic for partition creation
        primary_dim = partition_strategy_config["primary_dimension"]
        secondary_dims = partition_strategy_config.get("secondary_dimensions", [])
        partition_format = partition_strategy_config.get("partition_format", "flat")
        max_partitions = partition_strategy_config.get("max_partitions", 50)

        if partition_format == "hierarchical":
            # Create hierarchical partitions: date/doc_type/content_type
            partition_key_parts = [col(primary_dim)] + [
                col(dim) for dim in secondary_dims
            ]
            partition_key_col = concat_ws("/", *partition_key_parts)
        else:
            # Create flat partitions: date_doc_type_content_type
            partition_key_parts = [col(primary_dim)] + [
                col(dim) for dim in secondary_dims
            ]
            partition_key_col = concat_ws("_", *partition_key_parts)

        # Get partition statistics
        partition_stats = (
            files_with_dims.withColumn("partition_id", partition_key_col)
            .filter(col("partition_id") != "")
            .groupBy("partition_id")
            .count()
            .withColumnRenamed("count", "file_count")
        )

        # Apply business rules
        min_files = partition_strategy_config.get("min_files_per_partition", 1)
        valid_partitions = partition_stats.filter(col("file_count") >= min_files)

        # Limit number of partitions if needed
        if max_partitions:
            # Prioritize partitions with more files
            valid_partitions = valid_partitions.orderBy(col("file_count").desc()).limit(
                max_partitions
            )

        partitions = [row.partition_id for row in valid_partitions.collect()]

        # Get statistics for logging
        total_files = files_with_dims.count()
        files_in_valid_partitions = valid_partitions.agg(
            {"file_count": "sum"}
        ).collect()[0][0]

        if logger:
            logger.log(
                "rule_based_partitions_created",
                "info",
                {
                    "partitions_created": len(partitions),
                    "total_files": total_files,
                    "files_in_partitions": files_in_valid_partitions,
                    "coverage_percent": (
                        (files_in_valid_partitions / total_files * 100)
                        if total_files > 0
                        else 0
                    ),
                    "partition_format": partition_format,
                    "sample_partitions": partitions[:10],
                },
            )

        return partitions

    except Exception as e:
        if logger:
            logger.log(
                "rule_based_partition_discovery_failed", "error", {"error": str(e)}
            )
        return ["all"]


def discover_partitions_hash_based(
    spark: SparkSession,
    file_path_pattern: str,
    num_partitions: int = 10,
    logger: Optional[Logger] = None,
) -> List[str]:
    """
    Create synthetic partitions using hash-based bucketing
    Works when there's no natural business partitioning
    """
    try:
        # Get all files
        files_df = spark.read.format("binaryFile").load(file_path_pattern)

        # Create hash-based partitions using file path
        files_with_hash = files_df.select(
            input_file_name().alias("file_path")
        ).withColumn(
            "hash_partition", (hash(col("file_path")) % num_partitions).cast("string")
        )

        # Get unique hash partitions
        hash_partitions = [f"hash_{i}" for i in range(num_partitions)]

        if logger:
            logger.log(
                "hash_partitions_created",
                "info",
                {
                    "strategy": "hash_based",
                    "num_partitions": num_partitions,
                    "partitions": hash_partitions,
                },
            )

        return hash_partitions

    except Exception as e:
        if logger:
            logger.log("hash_partition_discovery_failed", "error", {"error": str(e)})
        return ["hash_0"]  # Fallback to single partition


def discover_partitions_size_based(
    spark: SparkSession,
    file_path_pattern: str,
    target_partition_size_mb: int = 1024,  # 1GB per partition
    logger: Optional[Logger] = None,
) -> List[str]:
    """
    Create partitions based on cumulative file size to handle data skew
    """
    try:
        # Get file sizes
        files_df = spark.read.format("binaryFile").load(file_path_pattern)
        files_with_size = files_df.select(
            input_file_name().alias("file_path"),
            (col("length") / (1024 * 1024)).alias("size_mb"),  # Convert to MB
        ).orderBy(
            "file_path"
        )  # Deterministic ordering

        # Collect file information
        files_info = files_with_size.collect()

        # Group files into size-based partitions
        partitions = []
        current_partition = []
        current_size = 0
        partition_id = 0

        for file_info in files_info:
            file_size = file_info.size_mb

            # If adding this file exceeds target size, start new partition
            if (
                current_size + file_size > target_partition_size_mb
                and current_partition
            ):
                partitions.append(
                    {
                        "partition_id": f"size_{partition_id}",
                        "files": current_partition.copy(),
                        "total_size_mb": current_size,
                    }
                )

                current_partition = [file_info.file_path]
                current_size = file_size
                partition_id += 1
            else:
                current_partition.append(file_info.file_path)
                current_size += file_size

        # Add final partition
        if current_partition:
            partitions.append(
                {
                    "partition_id": f"size_{partition_id}",
                    "files": current_partition,
                    "total_size_mb": current_size,
                }
            )

        # Store partition mapping for later use
        partition_mapping = {p["partition_id"]: p["files"] for p in partitions}

        # Cache this mapping (you could store in temp table or broadcast variable)
        spark.sparkContext.setLocalProperty("partition_mapping", str(partition_mapping))

        partition_ids = [p["partition_id"] for p in partitions]

        if logger:
            logger.log(
                "size_based_partitions_created",
                "info",
                {
                    "strategy": "size_based",
                    "target_size_mb": target_partition_size_mb,
                    "num_partitions": len(partition_ids),
                    "partition_details": partitions,
                },
            )

        return partition_ids

    except Exception as e:
        if logger:
            logger.log("size_partition_discovery_failed", "error", {"error": str(e)})
        return ["size_0"]


def discover_partitions_adaptive(
    spark: SparkSession,
    file_path_pattern: str,
    executor_memory_gb: int = 4,  # NEW: Consider worker memory
    max_budget_workers: int = 50,  # NEW: Budget constraint
    logger: Optional[Logger] = None,
) -> List[str]:
    """
    Auto-scaling aware adaptive partitioning
    Balances fault tolerance with optimal resource utilization
    """
    try:
        # Get dataset characteristics
        files_df = spark.read.format("binaryFile").load(file_path_pattern)

        file_stats = files_df.agg(
            count("*").alias("total_files"),
            sum(col("length") / (1024 * 1024 * 1024)).alias("total_size_gb"),
            avg(col("length") / (1024 * 1024)).alias("avg_size_mb"),
        ).collect()[0]

        total_files = file_stats.total_files
        total_size_gb = file_stats.total_size_gb or 0
        avg_size_mb = file_stats.avg_size_mb or 0

        # Calculate optimal partition size for auto-scaling
        target_partition_size_gb = executor_memory_gb * 1.0  # 1x worker memory

        # Determine strategy based on data characteristics and constraints
        if total_size_gb < 5:  # Small dataset
            strategy = "single"
            partitions = ["all"]

        elif total_size_gb / target_partition_size_gb > max_budget_workers:
            # Dataset too large for budget - use larger partitions
            strategy = "budget_constrained"
            actual_partition_size = total_size_gb / max_budget_workers
            num_partitions = max_budget_workers
            partitions = discover_partitions_size_based(
                spark, file_path_pattern, int(actual_partition_size * 1024), logger
            )

        elif avg_size_mb > 100:  # Large files
            strategy = "size_based"
            num_partitions = max(1, int(total_size_gb / target_partition_size_gb))
            partitions = discover_partitions_size_based(
                spark, file_path_pattern, int(target_partition_size_gb * 1024), logger
            )

        else:  # Many small files
            strategy = "file_count_based"
            files_per_partition = max(100, int(total_files / max_budget_workers))
            num_partitions = max(1, int(total_files / files_per_partition))
            partitions = discover_partitions_hash_based(
                spark, file_path_pattern, num_partitions, logger
            )

        if logger:
            logger.log(
                "auto_scaling_aware_partitioning",
                "info",
                {
                    "strategy": strategy,
                    "total_size_gb": total_size_gb,
                    "target_partition_size_gb": target_partition_size_gb,
                    "num_partitions": len(partitions),
                    "estimated_peak_workers": min(len(partitions), max_budget_workers),
                    "executor_memory_gb": executor_memory_gb,
                },
            )

        return partitions

    except Exception as e:
        if logger:
            logger.log("adaptive_partitioning_failed", "error", {"error": str(e)})
        return ["all"]


def discover_partitions(
    spark: SparkSession,
    file_path_pattern: str,
    partition_strategy: str = "adaptive",
    extraction_rules: dict[str, str] = None,  # NEW: pass extraction rules
    minio_config: dict = None,
    logger: Optional[Logger] = None,
    **strategy_params,
) -> Dict[str, Any]:
    """
    STAGE 1: Partition Discovery with enhanced rule-based support
    """
    discovery_start_time = time.time()

    try:
        if logger:
            logger.log(
                "partition_discovery_started",
                "info",
                {
                    "file_path_pattern": file_path_pattern,
                    "strategy": partition_strategy,
                    "has_extraction_rules": extraction_rules is not None,
                },
            )

        # Enhanced date-based partitioning with extraction rules
        if partition_strategy == "date":
            partitions = discover_partitions_date_based(
                spark,
                file_path_pattern,
                extraction_rules=extraction_rules,
                partition_dimensions=strategy_params.get(
                    "partition_dimensions", ["date"]
                ),
                partition_granularity=strategy_params.get(
                    "partition_granularity", "daily"
                ),
                logger=logger,
            )

        # NEW: Rule-based partitioning for complex business logic
        elif partition_strategy == "rule_based":
            if not extraction_rules:
                raise ValueError("extraction_rules required for rule_based strategy")

            partitions = discover_partitions_rule_based(
                spark,
                file_path_pattern,
                extraction_rules,
                strategy_params.get("partition_strategy_config", {}),
                logger,
            )

        # ... existing strategies (hash, size, adaptive, etc.)
        elif partition_strategy == "hash":
            partitions = discover_partitions_hash_based(
                spark,
                file_path_pattern,
                strategy_params.get("num_partitions", 10),
                logger,
            )
        elif partition_strategy == "size":
            partitions = discover_partitions_size_based(
                spark,
                file_path_pattern,
                strategy_params.get("target_size_mb", 1024),
                logger,
            )
        elif partition_strategy == "adaptive":
            partitions = discover_partitions_adaptive(
                spark,
                file_path_pattern,
                strategy_params.get("executor_memory_gb", 4),
                strategy_params.get("max_budget_workers", 50),
                logger,
            )
        else:
            # Fallback: no partitioning
            partitions = ["all"]

        discovery_time = int((time.time() - discovery_start_time) * 1000)

        discovery_result = {
            "status": "success",
            "partitions": partitions,
            "partition_count": len(partitions),
            "strategy_used": partition_strategy,
            "discovery_time_ms": discovery_time,
            "strategy_params": strategy_params,
        }

        if logger:
            logger.log(
                "partition_discovery_completed",
                "info",
                {
                    "partition_count": len(partitions),
                    "strategy": partition_strategy,
                    "discovery_time_ms": discovery_time,
                    "partitions": (
                        partitions[:10] if len(partitions) > 10 else partitions
                    ),  # Log first 10 for readability
                },
            )

        return discovery_result

    except Exception as e:
        discovery_time = int((time.time() - discovery_start_time) * 1000)

        if logger:
            logger.log(
                "partition_discovery_failed",
                "error",
                {
                    "file_path_pattern": file_path_pattern,
                    "strategy": partition_strategy,
                    "error": str(e),
                    "discovery_time_ms": discovery_time,
                },
            )

        return {
            "status": "failed",
            "partitions": [],
            "partition_count": 0,
            "strategy_used": partition_strategy,
            "discovery_time_ms": discovery_time,
            "error": str(e),
        }


def process_partition_default(
    spark: SparkSession,
    file_path_pattern: str,
    partition_id: str,
    processing_func: callable,
    logger: Optional[Logger] = None,
    fail_fast: bool = True,
    min_success_rate: float = 1.0,
    mode: str = "binaryFile",
    extraction_rules: dict[str, str] = None,
    limit: Optional[int] = None,
) -> DataFrame:
    """
    Configurable partition processing with explicit failure control

    Args:
        fail_fast: If True, fail immediately on any error (recommended for debugging)
        min_success_rate: Minimum success rate required (1.0 = all files must succeed)
    """

    try:
        # First, try to get list of individual files
        files_df = spark.read.format("binaryFile").load(file_path_pattern)
        file_paths = [row.path for row in files_df.select("path").collect()]

        # FAIL FAST MODE: Traditional all-or-nothing behavior (YOUR PREFERENCE)
        if fail_fast:
            if logger:
                logger.log(
                    "processing_mode",
                    "info",
                    {
                        "partition_id": partition_id,
                        "mode": "fail_fast",
                        "file_count": len(file_paths),
                    },
                )

            # Use read_files with extraction rules support
            raw_df = read_files(
                spark=spark,
                file_paths=file_path_pattern,
                mode=mode,
                extraction_rules=extraction_rules or {},
                logger=logger,
                limit=limit,
            )
            processed_df = processing_func(raw_df)

            if logger:
                logger.log(
                    "partition_processed_fail_fast",
                    "info",
                    {"partition_id": partition_id, "files_processed": len(file_paths)},
                )

            return processed_df

        # CONTROLLED FALLBACK MODE: Explicit partial success with thresholds
        else:
            if logger:
                logger.log(
                    "processing_mode",
                    "info",
                    {
                        "partition_id": partition_id,
                        "mode": "controlled_fallback",
                        "min_success_rate": min_success_rate,
                        "file_count": len(file_paths),
                    },
                )

            # Try batch first, then individual if needed
            try:
                raw_df = read_files(
                    spark=spark,
                    file_paths=file_path_pattern,
                    mode=mode,
                    extraction_rules=extraction_rules or {},
                    logger=logger,
                    limit=limit,
                )
                processed_df = processing_func(raw_df)

                return processed_df

            except Exception as batch_error:
                if logger:
                    logger.log(
                        "batch_failed_trying_individual",
                        "warning",
                        {
                            "partition_id": partition_id,
                            "batch_error": str(batch_error),
                            "file_count": len(file_paths),
                        },
                    )

                # Process files individually and check success rate
                processed_df = process_files_individually(
                    spark,
                    file_paths,
                    processing_func,
                    logger,
                    fail_fast=False,  # Allow partial success in individual processing
                    mode=mode,
                    extraction_rules=extraction_rules,
                )

                # Check if we meet minimum success rate
                success_rate = (
                    (
                        extract_metrics_from_logger(
                            logger, "individual_file_processing_complete"
                        )["success_rate"]
                    )
                    if len(file_paths) > 0
                    else 0
                )

                if success_rate < min_success_rate:
                    error_msg = f"Success rate {success_rate:.2%} below minimum {min_success_rate:.2%}"
                    if logger:
                        logger.log(
                            "insufficient_success_rate",
                            "error",
                            {
                                "partition_id": partition_id,
                                "success_rate": success_rate,
                                "min_required": min_success_rate,
                                "files_successful": extract_metrics_from_logger(
                                    logger, "individual_file_processing_complete"
                                )["files_successful"],
                                "files_failed": extract_metrics_from_logger(
                                    logger, "individual_file_processing_complete"
                                )["files_failed"],
                            },
                        )
                    raise Exception(error_msg)

                # Success rate is acceptable
                if logger:
                    logger.log(
                        "partial_success_accepted",
                        "warning",
                        {
                            "partition_id": partition_id,
                            "success_rate": success_rate,
                            "files_successful": extract_metrics_from_logger(
                                logger, "individual_file_processing_complete"
                            )["files_successful"],
                            "files_failed": extract_metrics_from_logger(
                                logger, "individual_file_processing_complete"
                            )["files_failed"],
                        },
                    )

                return processed_df

    except Exception as e:
        if logger:
            logger.log(
                "partition_processing_failed",
                "error",
                {"partition_id": partition_id, "error": str(e), "fail_fast": fail_fast},
            )
        raise


def process_partition_hash_based(
    spark: SparkSession,
    file_path_pattern: str,
    hash_partition_id: str,
    processing_func: callable,
    num_total_partitions: int,
    logger: Optional[Logger] = None,
    fail_fast: bool = True,
    min_success_rate: float = 1.0,
    mode: str = "binaryFile",
    extraction_rules: dict[str, str] = None,
    limit: Optional[int] = None,
) -> DataFrame:
    """
    Resilient hash-based partition processing with file-level error handling
    """
    try:
        # Extract partition number from hash_partition_id (e.g., "hash_3" -> 3)
        partition_num = int(hash_partition_id.split("_")[1])

        # Read ALL files but filter to this hash partition
        all_files_df = spark.read.format("binaryFile").load(file_path_pattern)

        # Filter files that belong to this hash partition
        partition_files_df = all_files_df.filter(
            (hash(input_file_name()) % num_total_partitions) == partition_num
        )

        # Convert back to actual data format and process
        file_paths = [row.path for row in partition_files_df.select("path").collect()]

        if logger:
            logger.log(
                "hash_partition_discovery",
                "info",
                {
                    "hash_partition": hash_partition_id,
                    "files_discovered": len(file_paths),
                },
            )

        if not file_paths:
            # Empty partition - return empty DataFrame with correct schema
            if logger:
                logger.log(
                    "hash_partition_empty",
                    "info",
                    {"hash_partition": hash_partition_id},
                )
            return spark.createDataFrame([], schema=get_expected_schema())

        # Use individual file processing with configurable failure behavior
        processed_df = process_files_individually(
            spark,
            file_paths,
            processing_func,
            logger,
            fail_fast,
            mode,
            extraction_rules,
        )

        if logger:
            metrics = extract_metrics_from_logger(
                logger, "individual_file_processing_complete"
            )
            logger.log(
                "hash_partition_processed",
                "info",
                {
                    "hash_partition": hash_partition_id,
                    "files_in_partition": len(file_paths),
                    "files_successful": metrics["files_successful"],
                    "files_failed": metrics["files_failed"],
                    "success_rate": metrics["success_rate"],
                },
            )

        return processed_df

    except Exception as e:
        if logger:
            logger.log(
                "hash_partition_failed",
                "error",
                {"hash_partition": hash_partition_id, "error": str(e)},
            )
        raise


def process_partition_size_based(
    spark: SparkSession,
    file_path_pattern: str,
    size_partition_id: str,
    processing_func: callable,
    logger: Optional[Logger] = None,
    fail_fast: bool = True,
    min_success_rate: float = 1.0,
    mode: str = "binaryFile",
    extraction_rules: dict[str, str] = None,
    limit: Optional[int] = None,
) -> DataFrame:
    """
    Resilient size-based partition processing with file-level error handling
    """
    try:
        # Retrieve partition mapping from SparkContext
        partition_mapping_str = spark.sparkContext.getLocalProperty("partition_mapping")
        if not partition_mapping_str:
            raise Exception("Partition mapping not found in SparkContext")

        partition_mapping = eval(
            partition_mapping_str
        )  # In production, use proper serialization

        # Get files for this partition
        partition_files = partition_mapping.get(size_partition_id, [])

        if logger:
            logger.log(
                "size_partition_discovery",
                "info",
                {
                    "size_partition": size_partition_id,
                    "files_discovered": len(partition_files),
                },
            )

        if not partition_files:
            if logger:
                logger.log(
                    "size_partition_empty",
                    "info",
                    {"size_partition": size_partition_id},
                )
            return spark.createDataFrame([], schema=get_expected_schema())

        # Use individual file processing with configurable failure behavior
        processed_df = process_files_individually(
            spark,
            partition_files,
            processing_func,
            logger,
            fail_fast,
            mode,
            extraction_rules,
        )

        if logger:
            metrics = extract_metrics_from_logger(
                logger, "individual_file_processing_complete"
            )
            logger.log(
                "size_partition_processed",
                "info",
                {
                    "size_partition": size_partition_id,
                    "files_in_partition": len(partition_files),
                    "files_successful": metrics["files_successful"],
                    "files_failed": metrics["files_failed"],
                    "success_rate": metrics["success_rate"],
                },
            )

        return processed_df

    except Exception as e:
        if logger:
            logger.log(
                "size_partition_failed",
                "error",
                {"size_partition": size_partition_id, "error": str(e)},
            )
        raise


def process_partition(
    spark: SparkSession,
    file_path_pattern: str,
    partition_id: str,
    processing_func: callable,
    partition_strategy: str = "adaptive",
    max_retries: int = 3,
    retry_delay_seconds: int = 30,
    fail_fast: bool = True,
    min_success_rate: float = 1.0,
    mode: str = "binaryFile",
    extraction_rules: dict[str, str] = None,
    limit: Optional[int] = None,
    logger: Optional[Logger] = None,
    temp_storage_path: str = None,
    job_id: str = None,
    cleanup_policy: str = "after_success",  # NEW: configurable cleanup
    **strategy_params,
) -> Dict[str, Any]:
    """Enhanced partition processing with flexible intermediate storage"""

    result = {
        "partition_id": partition_id,
        "status": "unknown",
        "processed_df": None,
        "files_attempted": 0,
        "files_successful": 0,
        "files_failed": 0,
        "failed_files": [],
        "error_details": [],
        "retry_count": 0,
        "processing_time_ms": 0,
    }

    start_time = time.time()

    for attempt in range(max_retries + 1):
        result["retry_count"] = attempt

        try:
            if logger:
                logger.log(
                    "partition_processing_attempt",
                    "info",
                    {
                        "partition_id": partition_id,
                        "attempt": attempt + 1,
                        "max_retries": max_retries,
                    },
                )

            # Different processing based on strategy
            if partition_strategy == "hash":
                processed_df = process_partition_hash_based(
                    spark,
                    file_path_pattern,
                    partition_id,
                    processing_func,
                    strategy_params.get("num_partitions", 10),
                    logger,
                    fail_fast,
                    min_success_rate,
                    mode,
                    extraction_rules,
                    limit,
                )
            elif partition_strategy == "size":
                processed_df = process_partition_size_based(
                    spark,
                    file_path_pattern,
                    partition_id,
                    processing_func,
                    logger,
                    fail_fast,
                    min_success_rate,
                    mode,
                    extraction_rules,
                    limit,
                )
            else:
                # Default/date-based/single partition processing
                processed_df = process_partition_default(
                    spark,
                    file_path_pattern,
                    partition_id,
                    processing_func,
                    logger,
                    fail_fast,
                    min_success_rate,
                    mode,
                    extraction_rules,
                    limit,
                )

            result["processed_df"] = processed_df
            result["status"] = "success"

            # Extract metrics from logger entries for result tracking
            metrics = extract_metrics_from_logger(logger)
            result["files_successful"] = metrics["files_successful"]
            result["files_failed"] = metrics["files_failed"]
            result["files_attempted"] = metrics["files_attempted"]

            if logger:
                logger.log(
                    "partition_processing_success",
                    "info",
                    {
                        "partition_id": partition_id,
                        "attempt": attempt + 1,
                        "files_successful": result["files_successful"],
                        "files_failed": result["files_failed"],
                    },
                )

            # NEW: Enhanced intermediate storage with metadata
            if temp_storage_path and processed_df is not None:
                record_count = processed_df.count()

                if record_count > 0:
                    # Save to intermediate storage with enhanced metadata
                    storage_result = save_partition_to_intermediate_storage(
                        processed_df=processed_df,
                        temp_storage_path=temp_storage_path,
                        job_id=job_id,
                        partition_id=partition_id,
                        logger=logger,
                    )

                    result["intermediate_file_path"] = storage_result["file_path"]
                    result["record_count"] = record_count
                    result["processed_df"] = None  # Clear from memory

                else:
                    if logger:
                        logger.log(
                            "partition_processed_but_empty",
                            "warning",
                            {"partition_id": partition_id},
                        )

            break  # Success, exit retry loop

        except Exception as e:
            result["error_details"].append(
                {
                    "attempt": attempt + 1,
                    "error": str(e),
                    "error_type": type(e).__name__,
                    "timestamp": datetime.utcnow().isoformat(),
                }
            )

            if logger:
                logger.log(
                    "partition_processing_attempt_failed",
                    "error",
                    {
                        "partition_id": partition_id,
                        "attempt": attempt + 1,
                        "error": str(e),
                        "error_type": type(e).__name__,
                    },
                )

            # If this is the last attempt, mark as failed
            if attempt == max_retries:
                result["status"] = "failed"
                if logger:
                    logger.log(
                        "partition_processing_final_failure",
                        "error",
                        {
                            "partition_id": partition_id,
                            "total_attempts": max_retries + 1,
                            "final_error": str(e),
                        },
                    )
            else:
                # Wait before retry (exponential backoff)
                retry_delay = retry_delay_seconds * (2**attempt)
                if logger:
                    logger.log(
                        "partition_processing_retry_delay",
                        "info",
                        {
                            "partition_id": partition_id,
                            "retry_delay_seconds": retry_delay,
                            "next_attempt": attempt + 2,
                        },
                    )
                time.sleep(retry_delay)

    result["processing_time_ms"] = int((time.time() - start_time) * 1000)
    return result


def insert_partitioned_data(
    spark: SparkSession,
    temp_storage_path: str,
    table_name: str,
    namespace: str,
    job_id: str,
    wap_branch: str,
    logger: Optional[Logger] = None,
) -> Dict[str, Any]:
    """
    Insert data using partitioned approach with WAP pattern
    """
    full_table_name = f"{namespace}.{table_name}.branch_{wap_branch}"

    try:
        intermediate_pattern = (
            f"{temp_storage_path.rstrip('/')}/{job_id}/partitions/*.parquet"
        )
        df = spark.read.parquet(intermediate_pattern)
        df_with_audit = add_audit_columns(df, job_id)

        # Write entire dataset to WAP branch
        df_with_audit.write.format("iceberg").option(
            "write.wap.enabled", "true"
        ).option("write.wap.id", job_id).mode("append").saveAsTable(
            f"{full_table_name}.branch_{wap_branch}"
        )
        # Write entire dataset to WAP branch
        df_with_audit.write.format("iceberg").option(
            "write.wap.enabled", "true"
        ).option("write.wap.id", job_id).mode("append").saveAsTable(
            f"{full_table_name}.branch_{wap_branch}"
        )

        record_count = df_with_audit.count()

        if logger:
            logger.log(
                "data_written_to_wap",
                "info",
                {
                    "table": full_table_name,
                    "wap_branch": wap_branch,
                    "record_count": record_count,
                    "job_id": job_id,
                },
            )

        return {
            "job_id": job_id,
            "wap_branch": wap_branch,
            "table_name": full_table_name,
            "records_written": record_count,
            "status": "written_to_wap",
        }

    except Exception as e:
        if logger:
            logger.log(
                "wap_write_failed",
                "error",
                {"table": full_table_name, "error": str(e), "job_id": job_id},
            )
        raise


def retry_failed_partitions(
    spark: SparkSession,
    file_path_pattern: str,
    failed_partitions: List[str],
    processing_func: callable,
    table_name: str,
    namespace: str,
    job_id: str,
    logger: Optional[Logger] = None,
) -> Dict[str, Any]:
    """
    Retry processing for failed partitions using WAP pattern
    """
    retry_branch = f"retry-{job_id}"
    main_wap_branch = f"wap-{job_id}"

    retry_results = {
        "job_id": job_id,
        "retry_branch": retry_branch,
        "retried_partitions": [],
        "still_failed_partitions": [],
    }

    for partition_id in failed_partitions:
        # Process the failed partition
        partition_result = process_partition(
            spark, file_path_pattern, partition_id, processing_func, logger=logger
        )

        if (
            partition_result["status"] == "success"
            and partition_result["processed_df"] is not None
        ):
            try:
                # Write to retry branch
                write_partition_to_wap_branch(
                    partition_result["processed_df"],
                    table_name,
                    namespace,
                    retry_branch,
                    partition_id,
                    job_id,
                )

                retry_results["retried_partitions"].append(partition_id)

                if logger:
                    logger.log(
                        "partition_retry_success",
                        "info",
                        {
                            "partition_id": partition_id,
                            "job_id": job_id,
                            "files_successful": partition_result["files_successful"],
                            "files_failed": partition_result["files_failed"],
                        },
                    )

            except Exception as e:
                retry_results["still_failed_partitions"].append(partition_id)
                if logger:
                    logger.log(
                        "partition_retry_write_failed",
                        "error",
                        {
                            "partition_id": partition_id,
                            "error": str(e),
                            "job_id": job_id,
                        },
                    )
        else:
            retry_results["still_failed_partitions"].append(partition_id)
            if logger:
                logger.log(
                    "partition_retry_processing_failed",
                    "error",
                    {
                        "partition_id": partition_id,
                        "job_id": job_id,
                        "error_details": partition_result.get("error_details", []),
                        "final_status": partition_result["status"],
                    },
                )

    return retry_results


def get_expected_schema():
    """Return expected schema for empty DataFrames during resilient processing"""
    return StructType(
        [
            StructField("file_path", StringType(), True),
            StructField("content", StringType(), True),
            StructField("loaded_at", TimestampType(), True),
            StructField("job_id", StringType(), True),
        ]
    )


def add_audit_columns(df: DataFrame, job_id: str) -> DataFrame:
    """Add audit columns to DataFrame for tracking"""
    return df.withColumn("job_id", lit(job_id)).withColumn(
        "loaded_at", current_timestamp()
    )


def process_all_partitions(
    spark: SparkSession,
    file_path_pattern: str,
    processing_func: callable,
    partitions: List[str],  # CHANGED: now takes discovered partitions as input
    partition_strategy: str = "adaptive",  # Keep for strategy-specific processing
    max_retries: int = 3,
    fail_fast: bool = True,
    min_success_rate: float = 1.0,
    mode: str = "binaryFile",
    extraction_rules: dict[str, str] = None,
    limit: Optional[int] = None,
    temp_storage_path: str = None,
    logger: Optional[Logger] = None,
    **strategy_params,
) -> Dict[str, Any]:
    """
    STAGE 2: Process discovered partitions with fault tolerance and intermediate storage

    Now takes partition list as input for better separation of concerns
    """

    job_start_time = time.time()
    job_id = logger.job_id if logger else "unknown"

    if logger:
        logger.log(
            "partition_processing_started",
            "info",
            {
                "total_partitions": len(partitions),
                "partition_strategy": partition_strategy,
                "temp_storage_enabled": temp_storage_path is not None,
                "job_id": job_id,
            },
        )

    results = {
        "job_id": job_id,
        "total_partitions": len(partitions),
        "successful_partitions": 0,
        "failed_partitions": 0,
        "partial_success_partitions": 0,
        "partition_results": {},
        "processing_time_ms": 0,
        "intermediate_file_paths": [],
    }

    # Validate inputs
    if not partitions:
        if logger:
            logger.log(
                "no_partitions_to_process",
                "warning",
                {"job_id": job_id},
            )

        results["processing_time_ms"] = int((time.time() - job_start_time) * 1000)
        return results

    for partition_id in partitions:
        partition_result = process_partition(
            spark,
            file_path_pattern,
            partition_id,
            processing_func,
            partition_strategy,
            max_retries,
            30,  # retry_delay_seconds
            fail_fast,
            min_success_rate,
            mode,
            extraction_rules,
            limit,
            temp_storage_path=temp_storage_path,
            job_id=job_id,
            logger=logger,
            **strategy_params,
        )

        results["partition_results"][partition_id] = partition_result

        # Categorize results and collect file paths
        if partition_result["status"] == "success":
            if partition_result["files_failed"] == 0:
                results["successful_partitions"] += 1
            else:
                results["partial_success_partitions"] += 1

            # Collect intermediate file paths
            if partition_result.get("intermediate_file_path"):
                results["intermediate_file_paths"].append(
                    partition_result["intermediate_file_path"]
                )
        else:
            results["failed_partitions"] += 1

    # Calculate summary metrics
    total_files_attempted = sum(
        r["files_attempted"] for r in results["partition_results"].values()
    )
    total_files_successful = sum(
        r["files_successful"] for r in results["partition_results"].values()
    )
    total_files_failed = sum(
        r["files_failed"] for r in results["partition_results"].values()
    )

    results["summary"] = {
        "overall_success_rate": (
            results["successful_partitions"] / len(partitions) if partitions else 0
        ),
        "file_success_rate": (
            total_files_successful / total_files_attempted
            if total_files_attempted > 0
            else 0
        ),
        "total_files_attempted": total_files_attempted,
        "total_files_successful": total_files_successful,
        "total_files_failed": total_files_failed,
        "can_proceed_with_partial_data": total_files_successful > 0,
    }

    results["processing_time_ms"] = int((time.time() - job_start_time) * 1000)

    if logger:
        logger.log(
            "partition_processing_completed",
            "info",
            {
                "total_partitions": results["total_partitions"],
                "successful_partitions": results["successful_partitions"],
                "failed_partitions": results["failed_partitions"],
                "partial_success_partitions": results["partial_success_partitions"],
                "overall_success_rate": results["summary"]["overall_success_rate"],
                "file_success_rate": results["summary"]["file_success_rate"],
                "intermediate_files_created": len(results["intermediate_file_paths"]),
                "processing_time_ms": results["processing_time_ms"],
            },
        )

    return results


def extract_metrics_from_logger(
    logger: Logger, operation_filter: str = None
) -> Dict[str, Any]:
    """
    Extract business metrics from logger entries for decision making
    Replaces the need for result_tracker by leveraging existing logger data
    """
    entries = logger.get_log_entries()

    # Filter entries if needed
    if operation_filter:
        entries = [e for e in entries if operation_filter in e.get("operation", "")]

    metrics = {
        "files_successful": 0,
        "files_failed": 0,
        "files_attempted": 0,
        "failed_files": [],
        "success_rate": 0.0,
    }

    for entry in entries:
        # Extract file-level metrics from your existing logger entries
        if "files_successful" in entry:
            metrics["files_successful"] += entry.get("files_successful", 0)
        if "files_failed" in entry:
            metrics["files_failed"] += entry.get("files_failed", 0)
        if "files_discovered" in entry or "file_count" in entry:
            metrics["files_attempted"] += entry.get(
                "files_discovered", entry.get("file_count", 0)
            )
        if "failed_files" in entry:
            metrics["failed_files"].extend(entry.get("failed_files", []))

    # Calculate success rate
    if metrics["files_attempted"] > 0:
        metrics["success_rate"] = (
            metrics["files_successful"] / metrics["files_attempted"]
        )

    return metrics


def save_partition_to_intermediate_storage(
    processed_df: DataFrame,
    temp_storage_path: str,
    job_id: str,
    partition_id: str,
    logger: Optional[Logger] = None,
) -> Dict[str, Any]:
    """
    Save partition to intermediate storage with metadata
    Creates directory structure if it doesn't exist
    """

    storage_start_time = time.time()

    try:
        # Create structured path: temp_storage_path/job_id/partitions/partition_id.parquet
        partition_file_path = f"{temp_storage_path.rstrip('/')}/{job_id}/partitions/partition_{partition_id}.parquet"

        # Add metadata for tracking
        df_with_metadata = (
            processed_df.withColumn("_partition_id", lit(partition_id))
            .withColumn("_job_id", lit(job_id))
            .withColumn("_saved_at", current_timestamp())
            .withColumn(
                "_retention_until", current_timestamp() + expr("INTERVAL 7 DAYS")
            )  # 7-day retention
        )

        record_count = df_with_metadata.count()

        # Write to intermediate storage (creates directories automatically)
        df_with_metadata.write.mode("overwrite").parquet(partition_file_path)

        storage_time = int((time.time() - storage_start_time) * 1000)

        if logger:
            logger.log(
                "partition_saved_to_intermediate_storage",
                "info",
                {
                    "partition_id": partition_id,
                    "file_path": partition_file_path,
                    "record_count": record_count,
                    "storage_time_ms": storage_time,
                    "job_id": job_id,
                    "retention_days": 7,
                },
            )

        return {
            "status": "success",
            "partition_id": partition_id,
            "file_path": partition_file_path,
            "record_count": record_count,
            "storage_time_ms": storage_time,
        }

    except Exception as e:
        storage_time = int((time.time() - storage_start_time) * 1000)

        if logger:
            logger.log(
                "partition_save_to_intermediate_failed",
                "error",
                {
                    "partition_id": partition_id,
                    "error": str(e),
                    "storage_time_ms": storage_time,
                    "job_id": job_id,
                },
            )
        raise


def cleanup_intermediate_storage(
    temp_storage_path: str,
    job_id: str,
    cleanup_policy: str = "after_success",  # "immediate", "after_success", "scheduled"
    retention_days: int = 7,
    logger: Optional[Logger] = None,
) -> Dict[str, Any]:
    """
    Flexible cleanup with different policies
    """
    cleanup_start_time = time.time()
    cleanup_path = f"{temp_storage_path.rstrip('/')}/{job_id}/"

    try:
        if cleanup_policy == "immediate":
            # Delete immediately (not recommended for production)
            result = _delete_intermediate_storage(cleanup_path, logger)

        elif cleanup_policy == "after_success":
            # Mark for scheduled cleanup but don't delete immediately
            result = _mark_for_cleanup(cleanup_path, retention_days, logger)

        elif cleanup_policy == "scheduled":
            # Run scheduled cleanup of expired data
            result = _cleanup_expired_intermediate_storage(temp_storage_path, logger)

        else:
            raise ValueError(f"Unknown cleanup_policy: {cleanup_policy}")

        cleanup_time = int((time.time() - cleanup_start_time) * 1000)
        result["cleanup_time_ms"] = cleanup_time

        return result

    except Exception as e:
        cleanup_time = int((time.time() - cleanup_start_time) * 1000)

        if logger:
            logger.log(
                "intermediate_storage_cleanup_failed",
                "warning",  # Warning, not error - don't fail job for cleanup issues
                {
                    "cleanup_path": cleanup_path,
                    "error": str(e),
                    "job_id": job_id,
                    "cleanup_time_ms": cleanup_time,
                },
            )

        return {
            "status": "failed",
            "cleanup_path": cleanup_path,
            "error": str(e),
            "cleanup_time_ms": cleanup_time,
        }


def _mark_for_cleanup(
    cleanup_path: str, retention_days: int, logger: Optional[Logger] = None
):
    """Mark intermediate storage for future cleanup instead of immediate deletion"""

    try:
        from pyspark.sql import SparkSession

        spark = SparkSession.getActiveSession()

        # Create cleanup manifest for scheduled cleanup job
        cleanup_info = {
            "cleanup_path": cleanup_path,
            "marked_for_cleanup_at": datetime.utcnow().isoformat(),
            "cleanup_after": (
                datetime.utcnow() + timedelta(days=retention_days)
            ).isoformat(),
            "retention_days": retention_days,
            "status": "pending_cleanup",
        }

        # Store cleanup manifest (for scheduled cleanup job to process)
        manifest_path = f"{cleanup_path}/_cleanup_manifest.json"
        manifest_df = spark.createDataFrame([cleanup_info])
        manifest_df.write.mode("overwrite").json(manifest_path)

        if logger:
            logger.log(
                "intermediate_storage_marked_for_cleanup",
                "info",
                {
                    "cleanup_path": cleanup_path,
                    "retention_days": retention_days,
                    "cleanup_after": cleanup_info["cleanup_after"],
                },
            )

        return {
            "status": "marked_for_cleanup",
            "cleanup_path": cleanup_path,
            "retention_days": retention_days,
        }

    except Exception as e:
        if logger:
            logger.log("mark_for_cleanup_failed", "warning", {"error": str(e)})

        return {"status": "failed", "error": str(e)}


def _cleanup_expired_intermediate_storage(
    temp_storage_path: str, logger: Optional[Logger] = None
):
    """Scheduled cleanup job - deletes expired intermediate storage"""

    try:
        from pyspark.sql import SparkSession

        spark = SparkSession.getActiveSession()

        # Find all cleanup manifests
        manifest_pattern = f"{temp_storage_path}/**/_cleanup_manifest.json"

        try:
            manifests_df = spark.read.json(manifest_pattern)
            current_time = datetime.utcnow()

            # Find expired manifests
            expired_manifests = manifests_df.filter(
                col("cleanup_after") < lit(current_time.isoformat())
            ).collect()

            cleaned_paths = []

            for manifest in expired_manifests:
                cleanup_path = manifest.cleanup_path

                # Delete the intermediate storage
                _delete_intermediate_storage(cleanup_path, logger)
                cleaned_paths.append(cleanup_path)

            if logger:
                logger.log(
                    "scheduled_cleanup_completed",
                    "info",
                    {
                        "paths_cleaned": len(cleaned_paths),
                        "cleaned_paths": cleaned_paths[:10],  # Log first 10
                    },
                )

            return {
                "status": "success",
                "paths_cleaned": len(cleaned_paths),
                "cleaned_paths": cleaned_paths,
            }

        except Exception:
            # No manifests found or other issues
            return {"status": "no_expired_storage_found"}

    except Exception as e:
        if logger:
            logger.log("scheduled_cleanup_failed", "error", {"error": str(e)})

        return {"status": "failed", "error": str(e)}


def _delete_intermediate_storage(cleanup_path: str, logger: Optional[Logger] = None):
    """Actually delete intermediate storage from filesystem"""

    try:
        from pyspark.sql import SparkSession

        spark = SparkSession.getActiveSession()

        if logger:
            logger.log(
                "intermediate_storage_deleted",
                "info",
                {"cleanup_path": cleanup_path, "deleted": deleted},
            )

        return {"status": "deleted", "cleanup_path": cleanup_path, "deleted": deleted}

    except Exception as e:
        if logger:
            logger.log(
                "delete_intermediate_storage_failed",
                "error",
                {"cleanup_path": cleanup_path, "error": str(e)},
            )

        return {"status": "failed", "cleanup_path": cleanup_path, "error": str(e)}


def discover_files(
    spark: SparkSession,
    file_path_pattern: str,
    extraction_rules: dict[str, str] = None,
    logger: Optional[Logger] = None,
) -> DataFrame:
    """
    Use Spark to discover all files with their sizes and metadata
    Fixed with more robust type handling
    """

    discovery_start_time = time.time()

    try:
        if logger:
            logger.log(
                "file_discovery_with_sizes_started",
                "info",
                {
                    "file_path_pattern": file_path_pattern,
                    "has_extraction_rules": extraction_rules is not None,
                },
            )

        # Read file metadata using binaryFile format
        files_metadata_df = spark.read.format("binaryFile").load(file_path_pattern)

        # Extract basic file information with robust type handling
        files_with_sizes_df = files_metadata_df.select(
            input_file_name().alias("file_path"),
            # ROBUST: Handle any type issues with length column
            when(
                col("length").isNotNull()
                & (col("length").cast("bigint").isNotNull())
                & (col("length").cast("bigint") >= 0),
                col("length").cast("bigint").cast("double")
                / 1048576.0,  # Convert to MB
            )
            .otherwise(0.0)
            .cast("double")
            .alias("size_mb"),
            when(
                col("length").isNotNull()
                & (col("length").cast("bigint").isNotNull())
                & (col("length").cast("bigint") >= 0),
                col("length").cast("bigint"),
            )
            .otherwise(0)
            .cast("bigint")
            .alias("size_bytes"),
            col("modificationTime").alias("last_modified"),
        )

        # Apply extraction rules if provided
        if extraction_rules:
            for field_name, pattern in extraction_rules.items():
                files_with_sizes_df = files_with_sizes_df.withColumn(
                    field_name, regexp_extract(col("file_path"), pattern, 1)
                )

                # Filter out files where extraction failed (empty string)
                files_with_sizes_df = files_with_sizes_df.filter(col(field_name) != "")

        # Add discovery metadata
        files_with_sizes_df = files_with_sizes_df.withColumn(
            "discovered_at", current_timestamp()
        )

        # Cache this DataFrame since we'll use it multiple times
        files_with_sizes_df.cache()

        # Get summary statistics with extra-safe aggregation
        file_count = files_with_sizes_df.count()

        if file_count == 0:
            # Handle empty result set
            if logger:
                logger.log(
                    "no_files_discovered",
                    "warning",
                    {"file_path_pattern": file_path_pattern},
                )

            # Return empty DataFrame with correct schema
            from pyspark.sql.types import (
                StructType,
                StructField,
                StringType,
                DoubleType,
                LongType,
                TimestampType,
            )

            empty_schema = StructType(
                [
                    StructField("file_path", StringType(), True),
                    StructField("size_mb", DoubleType(), True),
                    StructField("size_bytes", LongType(), True),
                    StructField("last_modified", TimestampType(), True),
                    StructField("discovered_at", TimestampType(), True),
                ]
            )

            return spark.createDataFrame([], empty_schema)

        # EXTRA-SAFE: Cast all columns to ensure numeric types before aggregation
        safe_df = files_with_sizes_df.select(
            col("file_path"),
            col("size_mb").cast("double").alias("size_mb"),
            col("size_bytes").cast("bigint").alias("size_bytes"),
            col("last_modified"),
            col("discovered_at"),
        )

        # Use safer aggregation with explicit type casting
        size_stats = safe_df.select(
            sum(col("size_mb")).cast("double").alias("total_size_mb"),
            avg(col("size_mb")).cast("double").alias("avg_size_mb"),
            spark_max(col("size_mb")).cast("double").alias("max_size_mb"),
            spark_min(col("size_mb")).cast("double").alias("min_size_mb"),
            stddev(col("size_mb")).cast("double").alias("stddev_size_mb"),
        ).collect()[0]

        discovery_time = int((time.time() - discovery_start_time) * 1000)

        if logger:
            logger.log(
                "file_discovery_with_sizes_completed",
                "info",
                {
                    "total_files": file_count,
                    "total_size_mb": float(size_stats.total_size_mb or 0.0),
                    "avg_size_mb": float(size_stats.avg_size_mb or 0.0),
                    "max_size_mb": float(size_stats.max_size_mb or 0.0),
                    "min_size_mb": float(size_stats.min_size_mb or 0.0),
                    "size_variation": float(size_stats.stddev_size_mb or 0.0),
                    "discovery_time_ms": discovery_time,
                    "extraction_rules_applied": (
                        list(extraction_rules.keys()) if extraction_rules else []
                    ),
                },
            )

        return safe_df  # Return the safe DataFrame with properly typed columns

    except Exception as e:
        discovery_time = int((time.time() - discovery_start_time) * 1000)

        if logger:
            logger.log(
                "file_discovery_with_sizes_failed",
                "error",
                {
                    "file_path_pattern": file_path_pattern,
                    "error": str(e),
                    "discovery_time_ms": discovery_time,
                },
            )
        raise


def create_memory_aware_partitions(
    files_with_sizes_df: DataFrame,
    max_partition_memory_mb: int = 500,
    processing_overhead_factor: float = 3.0,  # Processing uses 3x raw file size
    spark: SparkSession = None,
    logger: Optional[Logger] = None,
) -> List[List[str]]:
    """
    Create memory-safe partitions based on actual file sizes

    Args:
        files_with_sizes_df: DataFrame from discover_files_with_sizes()
        max_partition_memory_mb: Maximum memory per partition (worker constraint)
        processing_overhead_factor: Multiplier for processing memory overhead

    Returns:
        List of partitions, where each partition is a list of file paths
    """

    partitioning_start_time = time.time()

    try:
        if logger:
            logger.log(
                "memory_aware_partitioning_started",
                "info",
                {
                    "max_partition_memory_mb": max_partition_memory_mb,
                    "processing_overhead_factor": processing_overhead_factor,
                },
            )

        # Collect file information (just metadata, not file contents)
        files_info = (
            files_with_sizes_df.select("file_path", "size_mb")
            .orderBy("size_mb")
            .collect()
        )  # Order by size for better packing

        if not files_info:
            if logger:
                logger.log("no_files_for_partitioning", "warning", {})
            return []

        # Create memory-aware partitions using bin packing algorithm
        partitions = []
        current_partition = []
        current_partition_memory = 0.0

        for file_info in files_info:
            file_path = file_info.file_path
            file_size_mb = file_info.size_mb or 0.1  # Minimum 0.1MB for empty files

            # Calculate estimated memory usage during processing
            estimated_memory_mb = file_size_mb * processing_overhead_factor

            # Check if this file would exceed partition memory limit
            if (
                current_partition_memory + estimated_memory_mb > max_partition_memory_mb
                and current_partition
            ):  # Don't create empty partitions

                # Start new partition
                partitions.append(current_partition)
                current_partition = [file_path]
                current_partition_memory = estimated_memory_mb

            else:
                # Add to current partition
                current_partition.append(file_path)
                current_partition_memory += estimated_memory_mb

        # Add the final partition
        if current_partition:
            partitions.append(current_partition)

        # Calculate statistics
        total_files = len(files_info)
        total_partitions = len(partitions)
        partition_sizes = [len(p) for p in partitions]

        partitioning_time = int((time.time() - partitioning_start_time) * 1000)

        if logger:
            logger.log(
                "memory_aware_partitioning_completed",
                "info",
                {
                    "total_files": total_files,
                    "total_partitions": total_partitions,
                    "avg_files_per_partition": (
                        total_files / total_partitions if total_partitions > 0 else 0
                    ),
                    "min_files_per_partition": (
                        min(partition_sizes) if partition_sizes else 0
                    ),
                    "max_files_per_partition": (
                        max(partition_sizes) if partition_sizes else 0
                    ),
                    "max_partition_memory_mb": max_partition_memory_mb,
                    "partitioning_time_ms": partitioning_time,
                    "partition_size_distribution": partition_sizes[
                        :10
                    ],  # First 10 for logging
                },
            )

        return partitions

    except Exception as e:
        partitioning_time = int((time.time() - partitioning_start_time) * 1000)

        if logger:
            logger.log(
                "memory_aware_partitioning_failed",
                "error",
                {"error": str(e), "partitioning_time_ms": partitioning_time},
            )
        raise


def create_partition_metadata(
    files_with_sizes_df: DataFrame,
    memory_safe_partitions: List[List[str]],
    processing_overhead_factor: float,
    logger: Optional[Logger] = None,
) -> List[Dict[str, Any]]:
    """
    Create metadata for memory-aware partitions
    Enhanced with robust error handling and validation
    """

    metadata_start_time = time.time()

    try:
        if logger:
            logger.log(
                "partition_metadata_creation_started",
                "info",
                {
                    "total_partitions": len(memory_safe_partitions),
                    "processing_overhead_factor": processing_overhead_factor,
                },
            )

        # VALIDATION: Check inputs
        if files_with_sizes_df is None:
            raise ValueError("files_with_sizes_df cannot be None")

        if not memory_safe_partitions:
            if logger:
                logger.log("no_partitions_provided", "warning", {})
            return []

        # VALIDATION: Check if the DataFrame has data and expected columns
        try:
            total_files_available = files_with_sizes_df.count()
            if total_files_available == 0:
                if logger:
                    logger.log("no_files_in_dataframe", "warning", {})
                return []

            # Verify required columns exist
            required_columns = {"file_path", "size_mb"}
            actual_columns = set(files_with_sizes_df.columns)
            missing_columns = required_columns - actual_columns

            if missing_columns:
                raise ValueError(
                    f"Missing required columns in files_with_sizes_df: {missing_columns}"
                )

        except Exception as validation_error:
            if logger:
                logger.log(
                    "dataframe_validation_failed",
                    "error",
                    {
                        "error": str(validation_error),
                        "available_columns": getattr(
                            files_with_sizes_df, "columns", "unknown"
                        ),
                    },
                )
            raise

        partition_metadata = []

        for idx, partition_files in enumerate(memory_safe_partitions):
            partition_id = f"memory_partition_{idx}"

            try:
                # VALIDATION: Check partition has files
                if not partition_files:
                    if logger:
                        logger.log(
                            "empty_partition_skipped",
                            "warning",
                            {"partition_id": partition_id},
                        )
                    continue

                # Enhanced filtering logic with validation
                if len(partition_files) > 1000:
                    # For very large partitions, use broadcast variable
                    from pyspark.sql import SparkSession

                    spark = SparkSession.getActiveSession()
                    if spark is None:
                        raise RuntimeError("No active SparkSession found")

                    broadcast_files = spark.sparkContext.broadcast(set(partition_files))

                    def is_in_partition(file_path):
                        if file_path is None:
                            return False
                        return file_path in broadcast_files.value

                    is_in_partition_udf = udf(is_in_partition, BooleanType())
                    partition_files_df = files_with_sizes_df.filter(
                        is_in_partition_udf(col("file_path"))
                    )
                else:
                    # Use isin() for smaller lists (more efficient)
                    # VALIDATION: Filter out None values from partition_files
                    valid_partition_files = [
                        f for f in partition_files if f is not None
                    ]
                    if not valid_partition_files:
                        if logger:
                            logger.log(
                                "partition_no_valid_files",
                                "warning",
                                {
                                    "partition_id": partition_id,
                                    "total_files": len(partition_files),
                                },
                            )
                        continue

                    partition_files_df = files_with_sizes_df.filter(
                        col("file_path").isin(valid_partition_files)
                    )

                # VALIDATION: Check if any files were found for this partition
                partition_file_count = partition_files_df.count()
                if partition_file_count == 0:
                    if logger:
                        logger.log(
                            "partition_no_matching_files",
                            "warning",
                            {
                                "partition_id": partition_id,
                                "files_in_partition": len(partition_files),
                                "sample_files": partition_files[
                                    :3
                                ],  # Log first 3 for debugging
                            },
                        )

                    # Create fallback metadata for empty partition
                    partition_metadata.append(
                        {
                            "partition_id": partition_id,
                            "file_paths": partition_files,
                            "file_count": 0,
                            "total_size_mb": 0.0,
                            "avg_size_mb": 0.0,
                            "estimated_memory_mb": 0.0,
                        }
                    )
                    continue

                # ENHANCED: Safe aggregation with validation
                try:
                    partition_stats_result = partition_files_df.select(
                        count("*").cast("int").alias("file_count"),
                        coalesce(sum(col("size_mb").cast("double")), lit(0.0))
                        .cast("double")
                        .alias("total_size_mb"),
                        coalesce(avg(col("size_mb").cast("double")), lit(0.0))
                        .cast("double")
                        .alias("avg_size_mb"),
                    ).collect()

                    # VALIDATION: Ensure we got results
                    if not partition_stats_result:
                        raise RuntimeError("Aggregation returned no results")

                    partition_stats = partition_stats_result[0]

                except Exception as aggregation_error:
                    if logger:
                        logger.log(
                            "partition_aggregation_failed",
                            "error",
                            {
                                "partition_id": partition_id,
                                "error": str(aggregation_error),
                                "error_type": type(aggregation_error).__name__,
                                "partition_file_count": partition_file_count,
                            },
                        )

                    # Create fallback metadata
                    partition_metadata.append(
                        {
                            "partition_id": partition_id,
                            "file_paths": partition_files,
                            "file_count": len(partition_files),
                            "total_size_mb": 0.0,  # Fallback
                            "avg_size_mb": 0.0,  # Fallback
                            "estimated_memory_mb": len(partition_files)
                            * 1.0
                            * processing_overhead_factor,
                        }
                    )
                    continue

                # ENHANCED: Safe type conversion with validation
                try:
                    file_count = (
                        int(partition_stats.file_count)
                        if partition_stats.file_count is not None
                        else 0
                    )
                    total_size_mb = (
                        float(partition_stats.total_size_mb)
                        if partition_stats.total_size_mb is not None
                        else 0.0
                    )
                    avg_size_mb = (
                        float(partition_stats.avg_size_mb)
                        if partition_stats.avg_size_mb is not None
                        else 0.0
                    )

                    # VALIDATION: Sanity check the values
                    if file_count < 0:
                        file_count = 0
                    if total_size_mb < 0:
                        total_size_mb = 0.0
                    if avg_size_mb < 0:
                        avg_size_mb = 0.0

                except (ValueError, TypeError, AttributeError) as conversion_error:
                    if logger:
                        logger.log(
                            "partition_stats_conversion_failed",
                            "error",
                            {
                                "partition_id": partition_id,
                                "error": str(conversion_error),
                                "raw_stats": str(partition_stats),
                            },
                        )

                    # Use fallback values
                    file_count = len(partition_files)
                    total_size_mb = 0.0
                    avg_size_mb = 0.0

                partition_metadata.append(
                    {
                        "partition_id": partition_id,
                        "file_paths": partition_files,
                        "file_count": file_count,
                        "total_size_mb": total_size_mb,
                        "avg_size_mb": avg_size_mb,
                        "estimated_memory_mb": total_size_mb
                        * processing_overhead_factor,
                    }
                )

                if logger:
                    logger.log(
                        "partition_metadata_created",
                        "debug",
                        {
                            "partition_id": partition_id,
                            "file_count": file_count,
                            "total_size_mb": total_size_mb,
                            "estimated_memory_mb": total_size_mb
                            * processing_overhead_factor,
                        },
                    )

            except Exception as partition_error:
                # Log specific partition error with more context
                if logger:
                    logger.log(
                        "partition_metadata_creation_error",
                        "error",
                        {
                            "partition_id": partition_id,
                            "partition_file_count": len(partition_files),
                            "error": str(partition_error),
                            "error_type": type(partition_error).__name__,
                            "sample_partition_files": (
                                partition_files[:3] if partition_files else []
                            ),
                        },
                    )

                # Create fallback metadata for failed partition
                partition_metadata.append(
                    {
                        "partition_id": partition_id,
                        "file_paths": partition_files,
                        "file_count": len(partition_files),
                        "total_size_mb": 0.0,  # Fallback
                        "avg_size_mb": 0.0,  # Fallback
                        "estimated_memory_mb": len(partition_files)
                        * 1.0
                        * processing_overhead_factor,  # Estimate 1MB per file
                    }
                )

        metadata_time = int((time.time() - metadata_start_time) * 1000)

        # ENHANCED: Safe summary calculations with validation
        try:
            # Validate partition_metadata structure before calculations
            valid_partitions = []
            for p in partition_metadata:
                if isinstance(p, dict) and all(
                    key in p for key in ["file_count", "total_size_mb"]
                ):
                    valid_partitions.append(p)
                else:
                    if logger:
                        logger.log(
                            "invalid_partition_metadata_skipped",
                            "warning",
                            {
                                "partition_data": str(p)[:200],  # Truncate for logging
                                "missing_keys": (
                                    [
                                        k
                                        for k in ["file_count", "total_size_mb"]
                                        if k not in p
                                    ]
                                    if isinstance(p, dict)
                                    else "not_dict"
                                ),
                            },
                        )

            # Safe calculations with type checking and fallbacks
            total_partitions = len(valid_partitions)

            # Calculate total files with type safety
            total_files = 0
            for p in valid_partitions:
                file_count = p.get("file_count", 0)
                if isinstance(file_count, (int, float)) and not isinstance(
                    file_count, bool
                ):
                    total_files += int(file_count)
                else:
                    if logger:
                        logger.log(
                            "invalid_file_count_skipped",
                            "debug",
                            {
                                "partition_id": p.get("partition_id", "unknown"),
                                "file_count_value": file_count,
                                "file_count_type": type(file_count).__name__,
                            },
                        )

            # Calculate total size with type safety
            total_size_mb = 0.0
            for p in valid_partitions:
                size_mb = p.get("total_size_mb", 0.0)
                if isinstance(size_mb, (int, float)) and not isinstance(size_mb, bool):
                    total_size_mb += float(size_mb)
                else:
                    if logger:
                        logger.log(
                            "invalid_size_mb_skipped",
                            "debug",
                            {
                                "partition_id": p.get("partition_id", "unknown"),
                                "size_mb_value": size_mb,
                                "size_mb_type": type(size_mb).__name__,
                            },
                        )

            if logger:
                logger.log(
                    "partition_metadata_creation_completed",
                    "info",
                    {
                        "total_partitions": total_partitions,
                        "total_files": total_files,
                        "total_size_mb": total_size_mb,
                        "metadata_creation_time_ms": metadata_time,
                        "valid_partitions": len(valid_partitions),
                        "skipped_partitions": len(partition_metadata)
                        - len(valid_partitions),
                    },
                )

        except Exception as summary_error:
            # Fallback logging if summary calculations fail
            if logger:
                logger.log(
                    "partition_metadata_summary_failed",
                    "error",
                    {
                        "summary_error": str(summary_error),
                        "summary_error_type": type(summary_error).__name__,
                        "raw_partition_count": len(partition_metadata),
                        "metadata_creation_time_ms": metadata_time,
                    },
                )
                # Try minimal logging
                try:
                    logger.log(
                        "partition_metadata_creation_completed_minimal",
                        "info",
                        {
                            "total_partitions": len(partition_metadata),
                            "metadata_creation_time_ms": metadata_time,
                        },
                    )
                except:
                    pass  # Give up on logging if even minimal logging fails

        return partition_metadata

    except Exception as e:
        metadata_time = int((time.time() - metadata_start_time) * 1000)

        if logger:
            logger.log(
                "partition_metadata_creation_failed",
                "error",
                {
                    "error": str(e),
                    "error_type": type(e).__name__,
                    "total_partitions": (
                        len(memory_safe_partitions) if memory_safe_partitions else 0
                    ),
                    "metadata_creation_time_ms": metadata_time,
                    "input_validation": {
                        "files_df_is_none": files_with_sizes_df is None,
                        "partitions_count": (
                            len(memory_safe_partitions) if memory_safe_partitions else 0
                        ),
                        "has_logger": logger is not None,
                    },
                    # ENHANCED: Add more debugging info
                    "debug_info": {
                        "partition_metadata_length": (
                            len(partition_metadata)
                            if "partition_metadata" in locals()
                            else "not_created"
                        ),
                        "last_successful_partition": (
                            partition_metadata[-1].get("partition_id")
                            if "partition_metadata" in locals() and partition_metadata
                            else "none"
                        ),
                    },
                },
            )
        raise Exception(f"Partition metadata creation failed: {str(e)}")


def create_partition_distribution_dataframe(
    spark: SparkSession,
    partition_metadata: List[Dict[str, Any]],
    logger: Optional[Logger] = None,
) -> DataFrame:
    """
    Convert partition metadata to DataFrame for mapInPandas distribution
    Each row represents a partition that will be processed by a Spark worker
    """

    try:
        if logger:
            logger.log(
                "creating_partition_distribution_dataframe",
                "info",
                {"total_partitions": len(partition_metadata)},
            )

        # Convert partition metadata to rows for distribution
        partition_rows = []
        for partition_meta in partition_metadata:
            # Serialize file paths as JSON string for DataFrame compatibility
            import json

            file_paths_json = json.dumps(partition_meta["file_paths"])

            partition_rows.append(
                {
                    "partition_id": partition_meta["partition_id"],
                    "file_paths_json": file_paths_json,  # JSON string of file paths
                    "file_count": partition_meta["file_count"],
                    "total_size_mb": partition_meta["total_size_mb"],
                    "estimated_memory_mb": partition_meta["estimated_memory_mb"],
                }
            )

        # Create DataFrame for distribution
        distribution_df = spark.createDataFrame(partition_rows)

        if logger:
            logger.log(
                "partition_distribution_dataframe_created",
                "info",
                {"partitions_for_distribution": len(partition_rows)},
            )

        return distribution_df

    except Exception as e:
        if logger:
            logger.log(
                "partition_distribution_dataframe_failed", "error", {"error": str(e)}
            )
        raise


def process_partition_batch(
    partition_batch_df,
    processing_func: callable,
    job_id: str,
    temp_storage_path: str = None,
    fail_fast: bool = True,
    mode: str = "json",
    extraction_rules: dict = None,
):
    """
    Standalone UDF function with flexible file reading and complete error handling
    """
    import pandas as pd
    import json
    import time
    import os
    from datetime import datetime
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, regexp_extract, input_file_name
    from pyspark.sql.types import StringType

    local_spark = SparkSession.getActiveSession()
    worker_id = f"worker_{os.getpid()}_{int(time.time())}"
    results = []

    for idx, row in partition_batch_df.iterrows():
        partition_id = row["partition_id"]
        file_paths_json = row["file_paths_json"]
        estimated_memory_mb = row["estimated_memory_mb"]

        partition_start_time = time.time()

        try:
            # Deserialize file paths
            file_paths = json.loads(file_paths_json)

            # FLEXIBLE FILE READING (adapted from read_files)
            if mode == "text":
                partition_df = local_spark.read.format("binaryFile").load(file_paths)
                partition_df = (
                    partition_df.withColumn(
                        "raw_text", col("content").cast(StringType())
                    )
                    .drop("content")
                    .withColumnRenamed("path", "file_path")
                )
            elif mode == "json":
                partition_df = local_spark.read.json(file_paths).withColumn(
                    "file_path", input_file_name()
                )
            elif mode == "parquet":
                partition_df = (
                    local_spark.read.format("parquet")
                    .load(file_paths)
                    .withColumn("file_path", input_file_name())
                )
            else:
                # Default: treat as specified format
                partition_df = (
                    local_spark.read.format(mode)
                    .load(file_paths)
                    .withColumn("file_path", input_file_name())
                )

            # Apply extraction rules if provided
            if extraction_rules:
                for field_name, pattern in extraction_rules.items():
                    partition_df = partition_df.withColumn(
                        field_name, regexp_extract(col("file_path"), pattern, 1)
                    )

            # Process the partition
            processed_partition_df = processing_func(partition_df)

            # Validate and save result
            record_count = processed_partition_df.count()
            output_path = None

            if record_count > 0 and temp_storage_path:
                output_path = f"{temp_storage_path}/{job_id}/partitions/{worker_id}_{partition_id}.parquet"
                processed_partition_df.write.mode("overwrite").parquet(output_path)

            partition_time = int((time.time() - partition_start_time) * 1000)

            results.append(
                {
                    "worker_id": worker_id,
                    "partition_id": partition_id,
                    "status": "success" if record_count > 0 else "failed",
                    "files_attempted": len(file_paths),
                    "files_successful": len(file_paths) if record_count > 0 else 0,
                    "files_failed": 0 if record_count > 0 else len(file_paths),
                    "record_count": record_count,
                    "output_path": output_path,
                    "processing_time_ms": partition_time,
                    "estimated_memory_mb": estimated_memory_mb,
                    "failed_files": (
                        "[]"
                        if record_count > 0
                        else json.dumps([{"error": "No records produced"}])
                    ),
                    "processed_at": datetime.utcnow().isoformat(),
                }
            )

        except Exception as partition_error:
            partition_time = int((time.time() - partition_start_time) * 1000)

            # COMPLETE EXCEPTION HANDLING
            results.append(
                {
                    "worker_id": worker_id,
                    "partition_id": partition_id,
                    "status": "failed",
                    "files_attempted": (
                        len(json.loads(file_paths_json)) if file_paths_json else 0
                    ),
                    "files_successful": 0,
                    "files_failed": (
                        len(json.loads(file_paths_json)) if file_paths_json else 0
                    ),
                    "record_count": 0,
                    "output_path": None,
                    "processing_time_ms": partition_time,
                    "estimated_memory_mb": estimated_memory_mb,
                    "failed_files": json.dumps(
                        [
                            {
                                "error": str(partition_error),
                                "error_type": type(partition_error).__name__,
                                "partition_id": partition_id,
                                "worker_id": worker_id,
                                "timestamp": datetime.utcnow().isoformat(),
                            }
                        ]
                    ),
                    "processed_at": datetime.utcnow().isoformat(),
                }
            )

            # FAIL FAST BEHAVIOR
            if fail_fast:
                # Re-raise the exception to stop entire job
                raise Exception(
                    f"Partition {partition_id} failed in fail-fast mode: {str(partition_error)}"
                )

            # If not fail_fast, continue to next partition (error is logged in results)

    return pd.DataFrame(results)


def process_partitions_with_mapinpandas(
    spark: SparkSession,
    partition_distribution_df: DataFrame,
    processing_func: callable,
    job_id: str,
    temp_storage_path: str = None,
    fail_fast: bool = True,
    mode: str = "json",
    extraction_rules: dict = None,
    logger: Optional[Logger] = None,
) -> DataFrame:
    """Fixed serialization by using broadcast variables"""

    if logger:
        partition_count = partition_distribution_df.count()
        logger.log(
            "mapinpandas_processing_started",
            "info",
            {
                "total_partitions": partition_count,
                "job_id": job_id,
                "fail_fast": fail_fast,
                "file_mode": mode,
            },
        )

    # Broadcast the parameters to avoid capturing them in closure
    broadcast_job_id = spark.sparkContext.broadcast(job_id)
    broadcast_temp_path = spark.sparkContext.broadcast(temp_storage_path)
    broadcast_fail_fast = spark.sparkContext.broadcast(fail_fast)
    broadcast_mode = spark.sparkContext.broadcast(mode)
    broadcast_extraction_rules = spark.sparkContext.broadcast(extraction_rules)

    def standalone_partition_udf(partition_batch_df):
        """Standalone UDF that gets parameters from broadcast variables"""
        import pandas as pd
        import json
        import time
        import os
        from datetime import datetime
        from pyspark.sql import SparkSession
        from pyspark.sql.functions import (
            col,
            regexp_extract,
            input_file_name,
            lit,
            current_timestamp,
        )
        from pyspark.sql.types import StringType

        # Get broadcast values
        job_id = broadcast_job_id.value
        temp_storage_path = broadcast_temp_path.value
        fail_fast = broadcast_fail_fast.value
        mode = broadcast_mode.value
        extraction_rules = broadcast_extraction_rules.value

        local_spark = SparkSession.getActiveSession()
        worker_id = f"worker_{os.getpid()}_{int(time.time())}"
        results = []

        for idx, row in partition_batch_df.iterrows():
            partition_id = row["partition_id"]
            file_paths_json = row["file_paths_json"]
            estimated_memory_mb = row["estimated_memory_mb"]

            partition_start_time = time.time()

            try:
                file_paths = json.loads(file_paths_json)

                # Read files based on mode
                if mode == "text":
                    partition_df = local_spark.read.format("binaryFile").load(
                        file_paths
                    )
                    partition_df = (
                        partition_df.withColumn(
                            "raw_text", col("content").cast(StringType())
                        )
                        .drop("content")
                        .withColumnRenamed("path", "file_path")
                    )
                elif mode == "json":
                    partition_df = local_spark.read.json(file_paths).withColumn(
                        "file_path", input_file_name()
                    )
                else:
                    partition_df = (
                        local_spark.read.format(mode)
                        .load(file_paths)
                        .withColumn("file_path", input_file_name())
                    )

                # Apply extraction rules
                if extraction_rules:
                    for field_name, pattern in extraction_rules.items():
                        partition_df = partition_df.withColumn(
                            field_name, regexp_extract(col("file_path"), pattern, 1)
                        )

                # Apply simple processing (replace with your business logic)
                processed_partition_df = partition_df.withColumn(
                    "job_id", lit(job_id)
                ).withColumn("loaded_at", current_timestamp())

                record_count = processed_partition_df.count()
                output_path = None

                if record_count > 0 and temp_storage_path:
                    output_path = f"{temp_storage_path}/{job_id}/partitions/{worker_id}_{partition_id}.parquet"
                    processed_partition_df.write.mode("overwrite").parquet(output_path)

                partition_time = int((time.time() - partition_start_time) * 1000)

                results.append(
                    {
                        "worker_id": worker_id,
                        "partition_id": partition_id,
                        "status": "success" if record_count > 0 else "failed",
                        "files_attempted": len(file_paths),
                        "files_successful": len(file_paths) if record_count > 0 else 0,
                        "files_failed": 0 if record_count > 0 else len(file_paths),
                        "record_count": record_count,
                        "output_path": output_path,
                        "processing_time_ms": partition_time,
                        "estimated_memory_mb": estimated_memory_mb,
                        "failed_files": "[]",
                        "processed_at": datetime.utcnow().isoformat(),
                    }
                )

            except Exception as partition_error:
                partition_time = int((time.time() - partition_start_time) * 1000)
                results.append(
                    {
                        "worker_id": worker_id,
                        "partition_id": partition_id,
                        "status": "failed",
                        "files_attempted": (
                            len(json.loads(file_paths_json)) if file_paths_json else 0
                        ),
                        "files_successful": 0,
                        "files_failed": (
                            len(json.loads(file_paths_json)) if file_paths_json else 0
                        ),
                        "record_count": 0,
                        "output_path": None,
                        "processing_time_ms": partition_time,
                        "estimated_memory_mb": estimated_memory_mb,
                        "failed_files": json.dumps([{"error": str(partition_error)}]),
                        "processed_at": datetime.utcnow().isoformat(),
                    }
                )

                if fail_fast:
                    raise Exception(
                        f"Partition {partition_id} failed: {str(partition_error)}"
                    )

        return pd.DataFrame(results)

    # Execute with broadcast variables
    processing_results_df = partition_distribution_df.mapInPandas(
        standalone_partition_udf, schema=create_processing_result_schema()
    )

    processing_results_df.cache()

    if logger:
        results_summary = processing_results_df.groupBy("status").count().collect()
        for result in results_summary:
            logger.log(
                f"partitions_{result.status}",
                "info",
                {"count": result["count"], "job_id": job_id},
            )

    return processing_results_df


def create_processing_result_schema():
    """
    Define the schema for partition processing results returned by mapInPandas
    Must match the DataFrame structure returned by process_partition_batch
    """
    return StructType(
        [
            StructField("worker_id", StringType(), True),
            StructField("partition_id", StringType(), True),
            StructField("status", StringType(), True),  # "success" or "failed"
            StructField("files_attempted", IntegerType(), True),
            StructField("files_successful", IntegerType(), True),
            StructField("files_failed", IntegerType(), True),
            StructField("record_count", LongType(), True),
            StructField(
                "output_path", StringType(), True
            ),  # Path to intermediate storage
            StructField("processing_time_ms", LongType(), True),
            StructField("estimated_memory_mb", DoubleType(), True),
            StructField(
                "failed_files", StringType(), True
            ),  # JSON string of failed file details
            StructField("processed_at", StringType(), True),  # ISO timestamp
        ]
    )


def process_partitions_spark_connect_native(
    spark: SparkSession,
    partition_distribution_df: DataFrame,
    processing_func: callable,  # We'll implement the logic directly
    job_id: str,
    temp_storage_path: str = None,
    fail_fast: bool = True,
    mode: str = "json",
    extraction_rules: dict = None,
    logger: Optional[Logger] = None,
) -> DataFrame:
    """Pure Spark Connect approach using DataFrame operations"""

    if logger:
        partition_count = partition_distribution_df.count()
        logger.log(
            "native_spark_connect_processing_started",
            "info",
            {
                "total_partitions": partition_count,
                "job_id": job_id,
                "mode": mode,
            },
        )

    results = []

    # Process each partition on the driver (Spark Connect compatible)
    for row in partition_distribution_df.collect():
        partition_id = row.partition_id
        file_paths_json = row.file_paths_json
        estimated_memory_mb = row.estimated_memory_mb

        partition_start_time = time.time()

        try:
            import json

            file_paths = json.loads(file_paths_json)

            if logger:
                logger.log(
                    "processing_partition_spark_connect",
                    "info",
                    {
                        "partition_id": partition_id,
                        "file_count": len(file_paths),
                    },
                )

            # Read files using DataFrame API
            if mode == "text":
                partition_df = spark.read.format("binaryFile").load(file_paths)
                partition_df = (
                    partition_df.withColumn("raw_text", col("content").cast("string"))
                    .drop("content")
                    .withColumnRenamed("path", "file_path")
                )
            elif mode == "json":
                partition_df = spark.read.json(file_paths).withColumn(
                    "file_path", input_file_name()
                )
            else:
                partition_df = (
                    spark.read.format(mode)
                    .load(file_paths)
                    .withColumn("file_path", input_file_name())
                )

            # Apply extraction rules using DataFrame operations
            if extraction_rules:
                for field_name, pattern in extraction_rules.items():
                    partition_df = partition_df.withColumn(
                        field_name, regexp_extract(col("file_path"), pattern, 1)
                    )

            # Apply simple processing (replace with your actual logic)
            processed_df = partition_df.withColumn("job_id", lit(job_id)).withColumn(
                "loaded_at", current_timestamp()
            )

            record_count = processed_df.count()
            output_path = None

            if record_count > 0 and temp_storage_path:
                output_path = (
                    f"{temp_storage_path}/{job_id}/partitions/{partition_id}.parquet"
                )
                processed_df.write.mode("overwrite").parquet(output_path)

            partition_time = int((time.time() - partition_start_time) * 1000)

            result = {
                "worker_id": "driver",  # Processing on driver
                "partition_id": partition_id,
                "status": "success" if record_count > 0 else "failed",
                "files_attempted": len(file_paths),
                "files_successful": len(file_paths) if record_count > 0 else 0,
                "files_failed": 0 if record_count > 0 else len(file_paths),
                "record_count": record_count,
                "output_path": output_path,
                "processing_time_ms": partition_time,
                "estimated_memory_mb": estimated_memory_mb,
                "failed_files": "[]",
                "processed_at": datetime.utcnow().isoformat(),
            }

            results.append(result)

            if logger:
                logger.log(
                    "partition_processed_spark_connect",
                    "info",
                    {
                        "partition_id": partition_id,
                        "record_count": record_count,
                        "processing_time_ms": partition_time,
                    },
                )

        except Exception as partition_error:
            partition_time = int((time.time() - partition_start_time) * 1000)

            result = {
                "worker_id": "driver",
                "partition_id": partition_id,
                "status": "failed",
                "files_attempted": len(file_paths) if "file_paths" in locals() else 0,
                "files_successful": 0,
                "files_failed": len(file_paths) if "file_paths" in locals() else 0,
                "record_count": 0,
                "output_path": None,
                "processing_time_ms": partition_time,
                "estimated_memory_mb": estimated_memory_mb,
                "failed_files": json.dumps([{"error": str(partition_error)}]),
                "processed_at": datetime.utcnow().isoformat(),
            }

            results.append(result)

            if logger:
                logger.log(
                    "partition_failed_spark_connect",
                    "error",
                    {
                        "partition_id": partition_id,
                        "error": str(partition_error),
                    },
                )

            if fail_fast:
                raise Exception(
                    f"Partition {partition_id} failed: {str(partition_error)}"
                )

    # Convert results to DataFrame
    processing_results_df = spark.createDataFrame(
        results, schema=create_processing_result_schema()
    )

    if logger:
        results_summary = processing_results_df.groupBy("status").count().collect()
        for result in results_summary:
            logger.log(
                f"final_results_spark_connect",
                "info",
                {"status": result.status, "count": result["count"]},
            )

    return processing_results_df
