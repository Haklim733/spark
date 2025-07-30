#!/usr/bin/env python3
"""
Dagster Assets for Spark Log Parsing Pipeline
Comprehensive log discovery, parsing, correlation, and Iceberg storage
"""

import time
import os
import signal
from typing import Optional

from dagster import (
    asset,
    AssetExecutionContext,
    Config,
    MaterializeResult,
    MetadataValue,
    get_dagster_logger,
    AssetKey,
)

from src.utils.log_parser import LogParser
from src.utils.session import create_spark_session, SparkVersion


class SparkLogsConfig(Config):
    """Configuration for Spark logs parsing"""

    app_name: Optional[str] = None
    job_id: Optional[str] = None  # NEW: specific job run ID
    run_status: Optional[str] = None  # NEW: track run status

    # Log discovery - Use the correct path in Dagster container
    spark_logs_dir: str = (
        "/opt/dagster/app/spark-logs"  # FIXED: Use Dagster container path
    )
    include_hybrid_logs: bool = True
    include_event_logs: bool = True

    # Processing limits
    max_log_files: Optional[int] = 100  # Limit to 100 files by default
    max_log_entries: Optional[int] = 10000  # Limit to 10k entries by default

    # Database configuration
    namespace: str = "dataops"
    table_name: str = "logs"

    # Processing configuration
    batch_size: int = 10000  # Records per batch for large log processing

    # Spark configuration
    app_name_prefix: str = "dagster_log_parser"  # FIXED: Updated name

    # Timeout configuration
    upload_timeout_seconds: int = 300  # 5 minutes timeout


@asset(
    group_name="spark_log_parsing",
    description="Discover and validate Spark log files for a specific app/job run",
    compute_kind="python",
)
def spark_log_files_discovered(
    context: AssetExecutionContext,
    config: SparkLogsConfig,
) -> MaterializeResult:
    """Discover and validate log files with optional filtering by app_name and job_id"""
    logger = get_dagster_logger()
    start_time = time.time()

    try:
        logger.info(f"🔍 Starting log discovery and validation")
        logger.info(f" Base log directory: {config.spark_logs_dir}")
        logger.info(f" Target app_name: {config.app_name}")
        logger.info(f"🎯 Target job_id: {config.job_id}")
        logger.info(f"🎯 Run status: {config.run_status}")
        logger.info(f"🏃 Dagster run_id: {context.run_id}")

        # DEBUG: Check if directory exists
        if os.path.exists(config.spark_logs_dir):
            logger.info(f"✅ Log directory exists: {config.spark_logs_dir}")
            logger.info(f" Directory contents: {os.listdir(config.spark_logs_dir)}")
        else:
            logger.error(f"❌ Log directory does not exist: {config.spark_logs_dir}")
            # Try alternative paths
            alt_paths = [
                "./spark-logs",
                "/opt/bitnami/spark/logs",
                "/opt/dagster/app/spark-logs",
            ]
            for alt_path in alt_paths:
                if os.path.exists(alt_path):
                    logger.info(f"✅ Found alternative path: {alt_path}")
                    logger.info(f" Contents: {os.listdir(alt_path)}")
                    break
            else:
                logger.error("❌ No log directories found in any expected location")

        job_id = f"log_discovery_{int(time.time())}"

        log_parser = LogParser(
            job_id=job_id,
            spark_logs_dir=config.spark_logs_dir,
            dagster_run_id=context.run_id,
        )

        # Discover all log files
        logger.info("🔍 Discovering all log files...")
        log_files = log_parser.discover_log_files()

        # DEBUG: Show what was discovered
        logger.info(f"📊 Initial discovery results:")
        for log_type, files in log_files.items():
            logger.info(f"   {log_type}: {len(files)} files")
            if files:
                logger.info(f"   Sample files: {files[:3]}")  # Show first 3 files

        # Filter for specific app logs if app_name is provided
        if config.app_name:
            logger.info(f"🎯 Filtering for app_name: {config.app_name}")
            app_log_dir = os.path.join(config.spark_logs_dir, "app", config.app_name)
            logger.info(f"📁 Looking in app directory: {app_log_dir}")

            if os.path.exists(app_log_dir):
                logger.info(f"✅ App directory exists: {app_log_dir}")
                logger.info(f"📂 App directory contents: {os.listdir(app_log_dir)}")
            else:
                logger.warning(f"⚠️ App directory does not exist: {app_log_dir}")

            if config.job_id:
                # Look for job-specific log file
                job_log_pattern = os.path.join(
                    app_log_dir, f"{config.job_id}-operations.log"
                )
                logger.info(f"🎯 Looking for job-specific log: {job_log_pattern}")

                if os.path.exists(job_log_pattern):
                    logger.info(f"✅ Found job-specific log: {job_log_pattern}")
                    log_files["app_logs"] = [job_log_pattern]
                else:
                    logger.warning(f"⚠️ Job-specific log not found: {job_log_pattern}")
                    # Fallback to app-level log
                    app_log_pattern = os.path.join(
                        app_log_dir, f"{config.app_name}-operations.log"
                    )
                    logger.info(f"🔄 Falling back to app-level log: {app_log_pattern}")

                    if os.path.exists(app_log_pattern):
                        logger.info(f"✅ Found app-level log: {app_log_pattern}")
                        log_files["app_logs"] = [app_log_pattern]
                    else:
                        logger.warning(f"⚠️ App-level log not found: {app_log_pattern}")
                        log_files["app_logs"] = []
            else:
                # Look for app-level log
                app_log_pattern = os.path.join(
                    app_log_dir, f"{config.app_name}-operations.log"
                )
                logger.info(f"🎯 Looking for app-level log: {app_log_pattern}")

                if os.path.exists(app_log_pattern):
                    logger.info(f"✅ Found app-level log: {app_log_pattern}")
                    log_files["app_logs"] = [app_log_pattern]
                else:
                    logger.warning(f"⚠️ App-level log not found: {app_log_pattern}")
                    log_files["app_logs"] = []
        else:
            logger.info("ℹ️ No app_name provided - will process all discovered logs")

        # DEBUG: Show final log files after filtering
        logger.info(f"📊 Final log files after filtering:")
        for log_type, files in log_files.items():
            logger.info(f"   {log_type}: {len(files)} files")
            if files:
                logger.info(f"   Files: {files}")

        # Calculate totals
        total_files = sum(len(files) for files in log_files.values())
        file_sizes = {}
        validation_results = {}

        logger.info(f"🔍 Validating {total_files} log files...")

        for log_type, files in log_files.items():
            total_size = 0
            valid_files = 0
            invalid_files = 0

            logger.info(f"📋 Validating {log_type} files...")

            for file_path in files:
                logger.info(f"   Checking file: {file_path}")

                if os.path.exists(file_path):
                    file_size = os.path.getsize(file_path)
                    total_size += file_size
                    logger.info(f"     ✅ File exists, size: {file_size} bytes")

                    # Validate file is readable and has content
                    try:
                        with open(
                            file_path, "r", encoding="utf-8", errors="ignore"
                        ) as f:
                            first_line = f.readline().strip()
                            if first_line:  # File has content
                                valid_files += 1
                                logger.info(
                                    f"     ✅ File has content: {first_line[:100]}..."
                                )
                            else:
                                invalid_files += 1
                                logger.warning(f"     ⚠️ Empty log file: {file_path}")
                    except Exception as e:
                        invalid_files += 1
                        logger.warning(f"     ⚠️ Unreadable log file {file_path}: {e}")
                else:
                    invalid_files += 1
                    logger.warning(f"     ⚠️ Log file not found: {file_path}")

            file_sizes[log_type] = int(total_size)
            validation_results[log_type] = {
                "valid_files": valid_files,
                "invalid_files": invalid_files,
                "total_files": len(files),
            }

            logger.info(
                f"   📊 {log_type} validation complete: {valid_files} valid, {invalid_files} invalid"
            )

        total_size = int(sum(file_sizes.values()))
        total_valid_files = sum(
            result["valid_files"] for result in validation_results.values()
        )
        total_invalid_files = sum(
            result["invalid_files"] for result in validation_results.values()
        )

        execution_time = time.time() - start_time

        logger.info(f"✅ Discovery and validation completed:")
        logger.info(f"   📊 Total files: {total_files}")
        logger.info(f"   ✅ Valid files: {total_valid_files}")
        logger.info(f"   ❌ Invalid files: {total_invalid_files}")
        logger.info(f"    Total size: {total_size / (1024*1024):.2f}MB")
        logger.info(f"   ⏱️ Execution time: {execution_time:.2f}s")

        # Add context about what we're looking for
        if config.app_name:
            logger.info(f"🎯 Targeting app: {config.app_name}")
        if config.job_id:
            logger.info(f"🎯 Targeting job: {config.job_id}")
        if config.run_status:
            logger.info(f"🎯 Run status: {config.run_status}")

        # Validation warnings
        if total_invalid_files > 0:
            logger.warning(
                f"⚠️ Found {total_invalid_files} invalid/unreadable log files"
            )

        if total_valid_files == 0:
            logger.warning("⚠️ No valid log files found - upload may fail")
            logger.error("❌ CRITICAL: No log files found for processing!")

        return MaterializeResult(
            metadata={
                "total_files": MetadataValue.int(total_files),
                "valid_files": MetadataValue.int(total_valid_files),
                "invalid_files": MetadataValue.int(total_invalid_files),
                "total_size_mb": MetadataValue.float(total_size / (1024 * 1024)),
                "execution_time_seconds": MetadataValue.float(execution_time),
                "file_types": MetadataValue.json(file_sizes),
                "validation_results": MetadataValue.json(validation_results),
                "target_app": MetadataValue.text(config.app_name or "all"),
                "target_job": MetadataValue.text(config.job_id or "all"),
                "run_status": MetadataValue.text(config.run_status or "unknown"),
                "dagster_run_id": MetadataValue.text(context.run_id),
                "log_directory": MetadataValue.text(config.spark_logs_dir),
                "discovered_files": MetadataValue.json(
                    log_files
                ),  # Pass discovered files
            }
        )

    except Exception as e:
        logger.error(f"❌ Log discovery failed: {e}")
        logger.error(
            f"🔍 Debug info - app_name: {config.app_name}, job_id: {config.job_id}, run_id: {context.run_id}"
        )
        raise


@asset(
    group_name="spark_log_parsing",
    description="Upload parsed Spark logs to Iceberg table using comprehensive LogParser",
    compute_kind="spark",
    deps=[spark_log_files_discovered],
)
def spark_logs_uploaded_to_iceberg(
    context: AssetExecutionContext,
    config: SparkLogsConfig,
) -> MaterializeResult:
    """Upload parsed Spark logs to Iceberg table dataops.logs using LogParser"""
    logger = get_dagster_logger()
    start_time = time.time()

    def timeout_handler(signum, frame):
        raise TimeoutError(
            f"Upload operation timed out after {config.upload_timeout_seconds} seconds"
        )

    try:
        logger.info(
            f"📤 Uploading parsed logs to Iceberg table {config.namespace}.{config.table_name}"
        )
        logger.info(f"⏱️ Upload timeout set to {config.upload_timeout_seconds} seconds")

        # Set timeout
        signal.signal(signal.SIGALRM, timeout_handler)
        signal.alarm(config.upload_timeout_seconds)

        # Create Spark session
        spark = create_spark_session(
            app_name=f"{config.app_name_prefix}_log_upload_{int(time.time())}",
            spark_version=SparkVersion.SPARK_CONNECT_3_5,
        )

        # Get discovered files from the previous asset
        discovery_event = context.instance.get_latest_materialization_event(
            AssetKey("spark_log_files_discovered")
        )

        if not discovery_event:
            raise Exception(
                "No materialization event found for spark_log_files_discovered"
            )

        discovery_metadata = (
            discovery_event.dagster_event.event_specific_data.materialization.metadata
        )
        discovered_files = discovery_metadata.get(
            "discovered_files", MetadataValue.json({})
        ).value

        logger.info(f"📋 Using discovered files from previous asset:")
        for log_type, files in discovered_files.items():
            logger.info(f"   {log_type}: {len(files)} files")
            if files:
                logger.info(f"   Files: {files}")

        # FIXED: Use LogParser instead of SparkLogParser

        job_id = f"log_discovery_{int(time.time())}"

        log_parser = LogParser(
            job_id=job_id,
            spark_logs_dir=config.spark_logs_dir,
            dagster_run_id=context.run_id,
        )

        all_parsed_logs = []

        # Parse event logs if we have them and a specific job_id
        if config.job_id and discovered_files.get("event_logs"):
            logger.info(f" Parsing event logs for job_id: {config.job_id}")
            event_logs = log_parser.parse_event_logs(discovered_files["event_logs"])

            # Filter event logs for the specific job_id
            filtered_event_logs = []
            for log in event_logs:
                if log.get("spark_job_id") == config.job_id:
                    filtered_event_logs.append(log)

            all_parsed_logs.extend(filtered_event_logs)
            logger.info(
                f"✅ Found {len(filtered_event_logs)} event log entries for job_id: {config.job_id}"
            )

        # Parse hybrid logs (app-specific logs)
        hybrid_log_files = []

        # Use discovered app_logs
        if discovered_files.get("app_logs"):
            hybrid_log_files.extend(discovered_files["app_logs"])
            logger.info(f"📋 Using discovered app_logs: {discovered_files['app_logs']}")

        # Also include executor logs if we have job_id
        if config.job_id:
            for log_type in ["executor_stdout", "executor_stderr"]:
                if discovered_files.get(log_type):
                    hybrid_log_files.extend(discovered_files[log_type])
                    logger.info(
                        f"📋 Using discovered {log_type}: {len(discovered_files[log_type])} files"
                    )

        if hybrid_log_files:
            logger.info(f"📋 Parsing {len(hybrid_log_files)} hybrid log files")
            hybrid_logs = log_parser.parse_hybrid_logs(hybrid_log_files)

            # Filter hybrid logs for the specific job_id if available
            if config.job_id:
                filtered_hybrid_logs = []
                for log in hybrid_logs:
                    # Hybrid logs might not have job_id, so include them if they're from the right app
                    if (
                        log.get("spark_job_id") == config.job_id
                        or log.get("app_name") == config.app_name
                        or not log.get("spark_job_id")
                    ):  # Include logs without job_id from the right app
                        filtered_hybrid_logs.append(log)
                hybrid_logs = filtered_hybrid_logs

            all_parsed_logs.extend(hybrid_logs)
            logger.info(f"✅ Found {len(hybrid_logs)} hybrid log entries")

        # DEBUG: Additional logging for troubleshooting
        logger.info(f"🔍 DEBUG: all_parsed_logs count: {len(all_parsed_logs)}")
        if all_parsed_logs:
            logger.info(f"🔍 DEBUG: Sample log entry: {all_parsed_logs[0]}")
            
        # Correlate logs by job_id
        if all_parsed_logs:
            correlated_logs = log_parser.correlate_logs_by_job_id(all_parsed_logs)
            logger.info(f"🎯 Total correlated log entries: {len(correlated_logs)}")
            if correlated_logs:
                logger.info(f"🔍 DEBUG: Sample correlated log: {correlated_logs[0]}")
        else:
            correlated_logs = []
            logger.warning("⚠️ No log entries found to process")
            logger.warning(f"🔍 DEBUG: Discovery showed {len(discovered_files)} file types")
            logger.warning(f"🔍 DEBUG: Config - app_name: {config.app_name}, job_id: {config.job_id}")
            logger.warning(f"🔍 DEBUG: Discovered files summary: {list(discovered_files.keys())}")

        if correlated_logs:
            # Apply limits if configured
            if config.max_log_entries and len(correlated_logs) > config.max_log_entries:
                logger.warning(
                    f"⚠️ Limiting log entries from {len(correlated_logs)} to {config.max_log_entries}"
                )
                correlated_logs = correlated_logs[: config.max_log_entries]

            # Upload to Iceberg using the built-in method
            logger.info(
                f"📤 Starting upload to {config.namespace}.{config.table_name}..."
            )
            logger.info(f"🔍 DEBUG: About to save {len(correlated_logs)} logs to table")
            
            result = log_parser.save_to_iceberg(
                logs=correlated_logs,
                spark_session=spark,
                table_name=f"{config.namespace}.{config.table_name}",
            )

            total_entries = result.get("records_inserted", 0)
            upload_status = result.get("status", "unknown")
            
            if upload_status == "success":
                logger.info(
                    f"✅ Successfully uploaded {total_entries} log entries to {config.namespace}.{config.table_name}"
                )
            elif upload_status == "failed":
                error_msg = result.get("error", "Unknown error")
                logger.error(f"❌ Upload failed: {error_msg}")
                logger.error(f"🔍 DEBUG: Full result: {result}")
            else:
                logger.warning(f"⚠️ Upload completed with status: {upload_status}")
                logger.warning(f"🔍 DEBUG: Full result: {result}")
        else:
            logger.warning("⚠️ No log entries found to upload")
            result = {"records_inserted": 0, "status": "no_data"}

        # Clear timeout
        signal.alarm(0)
        execution_time = time.time() - start_time

        return MaterializeResult(
            metadata={
                "total_entries_uploaded": MetadataValue.int(
                    result.get("records_inserted", 0)
                ),
                "upload_status": MetadataValue.text(result.get("status", "unknown")),
                "execution_time_seconds": MetadataValue.float(execution_time),
                "target_table": MetadataValue.text(
                    f"{config.namespace}.{config.table_name}"
                ),
                "target_app": MetadataValue.text(config.app_name or "all"),
                "target_job": MetadataValue.text(config.job_id or "all"),
                "run_status": MetadataValue.text(config.run_status or "unknown"),
                "unique_job_ids": MetadataValue.int(result.get("unique_job_ids", 0)),
                "log_sources": MetadataValue.json(result.get("log_sources", [])),
                "log_types": MetadataValue.json(result.get("log_types", [])),
                "upload_timeout_seconds": MetadataValue.int(
                    config.upload_timeout_seconds
                ),
                "max_log_entries": MetadataValue.int(config.max_log_entries or 0),
                "event_logs_parsed": MetadataValue.int(
                    len(
                        [
                            log
                            for log in all_parsed_logs
                            if log.get("log_source") == "event_log"
                        ]
                    )
                ),
                "hybrid_logs_parsed": MetadataValue.int(
                    len(
                        [
                            log
                            for log in all_parsed_logs
                            if log.get("log_source") == "hybrid_logger"
                        ]
                    )
                ),
                "files_used": MetadataValue.json(
                    discovered_files
                ),  # Show which files were used
            }
        )

    except TimeoutError as e:
        logger.error(f"⏰ {e}")
        return MaterializeResult(
            metadata={
                "total_entries_uploaded": MetadataValue.int(0),
                "upload_status": MetadataValue.text("timeout"),
                "execution_time_seconds": MetadataValue.float(time.time() - start_time),
                "target_table": MetadataValue.text(
                    f"{config.namespace}.{config.table_name}"
                ),
                "error": MetadataValue.text(str(e)),
            }
        )
    except Exception as e:
        logger.error(f"❌ Log upload failed: {e}")
        raise
    finally:
        # Ensure timeout is cleared
        signal.alarm(0)


# Export assets
dataops_assets = [
    spark_log_files_discovered,
    spark_logs_uploaded_to_iceberg,
]
