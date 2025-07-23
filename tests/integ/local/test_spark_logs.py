#!/usr/bin/env python3
"""
Integration tests for Spark Logs processing pipeline using real MinIO data
"""

import pytest
import os
import time
import builtins
from src.utils.session import create_spark_session, SparkVersion
from src.utils.ddl import DDLLoader
from src.utils.log_parser import LogParser
from src.utils.logger import Logger


@pytest.fixture(scope="session")
def spark_session():
    """Create Spark session for testing"""
    spark = create_spark_session(
        app_name="test_spark_logs_integration",
        spark_version=SparkVersion.SPARK_CONNECT_3_5,
        catalog="iceberg",
    )
    yield spark
    spark.stop()


@pytest.fixture(scope="session")
def ddl_loader():
    """Create DDL loader instance"""
    return DDLLoader()


@pytest.fixture(scope="session")
def test_namespace(spark_session):
    """Create test namespace"""
    spark_session.sql("CREATE NAMESPACE IF NOT EXISTS test")
    return "test"


@pytest.fixture(scope="session")
def spark_logs_table(spark_session, ddl_loader, test_namespace):
    """Create spark_logs table using DDL loader"""
    ddl_content = ddl_loader.load_ddl("dataops_logs.sql")
    print(f"Original DDL:\n{ddl_content}")

    ddl = ddl_loader.modify_ddl(
        ddl_content=ddl_content,
        table_name="dataops.logs",
        new_table_name="test.logs",
    )
    ddl_loader.execute_iceberg_ddl(ddl, spark_session)
    return "test.logs"


def test_spark_logs_pipeline(spark_session, test_namespace, spark_logs_table):
    """Test spark logs pipeline: run job, generate logs, parse and upload to Iceberg"""

    # Step 1: Run a simple PySpark job that generates logs
    app_name = "test_spark_logs_integration"
    job_id = f"{app_name}_{int(time.time())}"

    with Logger(spark=spark_session, app_name=app_name) as logger:
        # Log the start of the test job
        logger.log(
            operation="test_job_start",
            status="started",
            metrics={"test_type": "integration", "job_id": job_id},
        )

        # Simulate some Spark operations
        logger.start_operation("data_processing", "create_test_data")

        # Create a simple DataFrame
        test_data = [("test1", 1), ("test2", 2), ("test3", 3)]
        df = spark_session.createDataFrame(test_data, ["name", "value"])

        # Perform some operations to generate metrics
        count = int(df.count())
        distinct_count = int(df.select("name").distinct().count())

        logger.end_operation(
            "create_test_data",
            result_metrics={
                "total_records": count,
                "distinct_names": distinct_count,
                "operation_type": "data_creation",
            },
        )

        # Simulate another operation
        logger.start_operation("data_processing", "filter_data")
        filtered_df = df.filter(df.value > 1)
        filtered_count = int(filtered_df.count())

        logger.end_operation(
            "filter_data",
            result_metrics={
                "filtered_records": filtered_count,
                "filter_condition": "value > 1",
            },
        )

        # Log completion
        logger.log(
            operation="test_job_complete",
            status="completed",
            metrics={
                "total_operations": 2,
                "final_record_count": filtered_count,
                "job_duration_seconds": 5,
            },
        )

    # Step 2: Parse the generated logs using LogParser
    log_parser = LogParser("./spark-logs")
    discovered_files = log_parser.discover_log_files()

    print(f"Discovered log files: {discovered_files}")

    # FIX: Use job_id in the log file path instead of app_name
    expected_log_file = f"./spark-logs/app/{app_name}/{job_id}-operations.log"
    assert os.path.exists(expected_log_file), f"Log file not found: {expected_log_file}"

    # Parse all logs
    parsed_logs = log_parser.parse_all_logs()
    print(f"Parsed logs: {len(parsed_logs)} total entries")

    # Step 3: Upload logs to Iceberg table
    if parsed_logs:
        # Use the built-in save_to_iceberg method
        result = log_parser.save_to_iceberg(
            logs=parsed_logs, spark_session=spark_session, table_name=spark_logs_table
        )

        print(f"Upload result: {result}")

        # Verify data was uploaded
        result_df = spark_session.sql(
            f"SELECT COUNT(*) as count FROM {spark_logs_table}"
        )
        uploaded_count = int(result_df.collect()[0]["count"])

        assert (
            uploaded_count > 0
        ), f"Expected logs to be uploaded, but found {uploaded_count} records"

        print(
            f"✅ Spark logs pipeline uploaded {uploaded_count} log entries to Iceberg"
        )

        # Additional verification: check log content
        log_entries_df = spark_session.sql(
            f"""
            SELECT 
                log_type,
                operation_name,
                status,
                COUNT(*) as entry_count
            FROM {spark_logs_table} 
            GROUP BY log_type, operation_name, status
            ORDER BY log_type, operation_name
            """
        )

        log_entries = log_entries_df.collect()
        assert len(log_entries) > 0, "Expected log entries to be uploaded"

        print(f"✅ Verified log entries by type:")
        for entry in log_entries:
            print(
                f"  {entry['log_type']}: {entry['operation_name']} ({entry['status']}) - {entry['entry_count']} entries"
            )

    else:
        pytest.fail("No logs were parsed")


def test_spark_logs_discovery(spark_session, test_namespace, spark_logs_table):
    """Test log discovery functionality"""

    log_parser = LogParser("./spark-logs")

    # Discover all logs
    discovered_files = log_parser.discover_log_files()

    print(f"Discovered files: {discovered_files}")

    # Should find some log files
    total_files = builtins.sum(len(files) for files in discovered_files.values())
    assert total_files > 0, f"No log files found"

    print(
        f"✅ Found {total_files} total log files across {len(discovered_files)} categories"
    )


def test_spark_logs_parsing_summary(spark_session, test_namespace, spark_logs_table):
    """Test log parsing summary functionality"""

    log_parser = LogParser("./spark-logs")

    # Parse all logs
    parsed_logs = log_parser.parse_all_logs()

    # Get parsing summary
    summary = log_parser.get_parsing_summary(parsed_logs)

    print(f"Parsing summary: {summary}")

    # FIX: Use 'total_logs' instead of 'total_entries'
    assert summary.get("total_logs", 0) > 0, "Expected some parsed log entries"

    print(f"✅ Successfully parsed {summary['total_logs']} total log entries")
    print(f"  - Unique job IDs: {summary.get('unique_job_ids', 0)}")
    print(f"  - Log sources: {summary.get('log_sources', [])}")
    print(f"  - Log types: {summary.get('log_types', [])}")
    print(f"  - Errors: {summary.get('error_count', 0)}")
