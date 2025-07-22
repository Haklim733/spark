#!/usr/bin/env python3
"""
Dagster Assets for Energy Data Ingestion Pipeline
Orchestrates PV data, site data, and system data processing
"""

import time
from typing import Dict, Any, Optional
from pathlib import Path

from dagster import (
    asset,
    AssetExecutionContext,
    Config,
    MaterializeResult,
    MetadataValue,
    get_dagster_logger,
    AssetKey,
)
from pyspark.sql import SparkSession

from src.energy.ingest_pvdata import main as pvdata_main
from src.energy.ingest_site import main as site_main
from src.energy.ingest_system import main as system_main
from src.utils.session import create_spark_session, SparkVersion


class EnergyDataConfig(Config):
    """Configuration for energy data ingestion"""

    # File path patterns
    pvdata_pattern: str = "s3a://raw/pvdata/**/**/**/**/*.parquet"
    site_pattern: str = "s3a://raw/site/*.parquet"
    system_pattern: str = "s3a://raw/system/*.parquet"

    # Database configuration
    namespace: str = "energy"
    pvdata_table: str = "pvdata"
    site_table: str = "site"
    system_table: str = "system"

    # Processing limits
    limit: Optional[int] = None  # No limit by default

    # Spark configuration
    app_name_prefix: str = "dagster_energy_ingestion"


@asset(
    group_name="energy_ingestion",
    description="Discover energy site data files for processing",
    compute_kind="spark",
)
def energy_site_files_discovered(
    context: AssetExecutionContext,
    config: EnergyDataConfig,
) -> MaterializeResult:
    """Discover energy site data files"""
    logger = get_dagster_logger()

    spark = create_spark_session(
        spark_version=SparkVersion.SPARK_CONNECT_3_5,
        app_name=f"{config.app_name_prefix}_site_discovery",
        catalog="iceberg",
    )

    try:
        site_files_df = spark.read.format("binaryFile").load(config.site_pattern)
        site_count = int(site_files_df.count())

        logger.info(f"🏗️ Discovered {site_count} site data files")

        return MaterializeResult(
            metadata={
                "site_files_count": MetadataValue.int(site_count),
                "site_pattern": MetadataValue.text(config.site_pattern),
            }
        )
    except Exception as e:
        logger.error(f"❌ Site files discovery failed: {e}")
        raise
    finally:
        spark.stop()


@asset(
    group_name="energy_ingestion",
    description="Discover energy system data files for processing",
    compute_kind="spark",
)
def energy_system_files_discovered(
    context: AssetExecutionContext,
    config: EnergyDataConfig,
) -> MaterializeResult:
    """Discover energy system data files"""
    logger = get_dagster_logger()

    spark = create_spark_session(
        spark_version=SparkVersion.SPARK_CONNECT_3_5,
        app_name=f"{config.app_name_prefix}_system_discovery",
        catalog="iceberg",
    )

    try:
        system_files_df = spark.read.format("binaryFile").load(config.system_pattern)
        system_count = int(system_files_df.count())

        logger.info(f"⚙️ Discovered {system_count} system data files")

        return MaterializeResult(
            metadata={
                "system_files_count": MetadataValue.int(system_count),
                "system_pattern": MetadataValue.text(config.system_pattern),
            }
        )
    except Exception as e:
        logger.error(f"❌ System files discovery failed: {e}")
        raise
    finally:
        spark.stop()


@asset(
    group_name="energy_ingestion",
    description="Discover energy PV data files for processing",
    compute_kind="spark",
)
def energy_pvdata_files_discovered(
    context: AssetExecutionContext,
    config: EnergyDataConfig,
) -> MaterializeResult:
    """Discover energy PV data files (large dataset)"""
    logger = get_dagster_logger()

    spark = create_spark_session(
        spark_version=SparkVersion.SPARK_CONNECT_3_5,
        app_name=f"{config.app_name_prefix}_pvdata_discovery",
        catalog="iceberg",
    )

    try:
        pvdata_files_df = spark.read.format("binaryFile").load(config.pvdata_pattern)
        pvdata_count = int(pvdata_files_df.count())

        logger.info(f"☀️ Discovered {pvdata_count} PV data files")

        return MaterializeResult(
            metadata={
                "pvdata_files_count": MetadataValue.int(pvdata_count),
                "pvdata_pattern": MetadataValue.text(config.pvdata_pattern),
            }
        )
    except Exception as e:
        logger.error(f"❌ PV data files discovery failed: {e}")
        raise
    finally:
        spark.stop()


@asset(
    group_name="energy_ingestion",
    description="Process energy site data into energy.site table",
    compute_kind="spark",
    deps=[energy_site_files_discovered],
)
def energy_site_data(
    context: AssetExecutionContext,
    config: EnergyDataConfig,
) -> MaterializeResult:
    """
    Process energy site data files and insert into energy.site table
    """
    logger = get_dagster_logger()

    start_time = time.time()

    try:
        logger.info(f"🏗️ Starting energy site data processing...")

        # Run site data ingestion
        job_metrics = site_main(
            namespace=config.namespace,
            table_name=config.site_table,
            file_path_pattern=config.site_pattern,
            limit=config.limit,
            spark_session=None,  # Let the function create its own session
        )

        execution_time = time.time() - start_time

        logger.info(
            f"✅ Site data processing completed: {job_metrics.get('records_inserted', 0)} records"
        )

        return MaterializeResult(
            metadata={
                "records_inserted": MetadataValue.int(
                    job_metrics.get("records_inserted", 0)
                ),
                "job_status": MetadataValue.text(
                    job_metrics.get("job_status", "unknown")
                ),
                "execution_time_seconds": MetadataValue.float(execution_time),
                "target_table": MetadataValue.text(
                    f"{config.namespace}.{config.site_table}"
                ),
                "successful_inserts": MetadataValue.int(
                    job_metrics.get("successful_inserts", 0)
                ),
                "failed_inserts": MetadataValue.int(
                    job_metrics.get("failed_inserts", 0)
                ),
            }
        )

    except Exception as e:
        logger.error(f"❌ Site data processing failed: {e}")
        raise  # This will fail the step and the pipeline


@asset(
    group_name="energy_ingestion",
    description="Process energy system data into energy.system table",
    compute_kind="spark",
    deps=[energy_system_files_discovered],
)
def energy_system_data(
    context: AssetExecutionContext,
    config: EnergyDataConfig,
) -> MaterializeResult:
    """
    Process energy system data files and insert into energy.system table
    """
    logger = get_dagster_logger()

    start_time = time.time()

    try:
        logger.info(f"⚙️ Starting energy system data processing...")

        # Run system data ingestion
        job_metrics = system_main(
            namespace=config.namespace,
            table_name=config.system_table,
            file_path_pattern=config.system_pattern,
            limit=config.limit,
            spark_session=None,  # Let the function create its own session
        )

        execution_time = time.time() - start_time

        logger.info(
            f"✅ System data processing completed: {job_metrics.get('records_inserted', 0)} records"
        )

        return MaterializeResult(
            metadata={
                "records_inserted": MetadataValue.int(
                    job_metrics.get("records_inserted", 0)
                ),
                "job_status": MetadataValue.text(
                    job_metrics.get("job_status", "unknown")
                ),
                "execution_time_seconds": MetadataValue.float(execution_time),
                "target_table": MetadataValue.text(
                    f"{config.namespace}.{config.system_table}"
                ),
                "successful_inserts": MetadataValue.int(
                    job_metrics.get("successful_inserts", 0)
                ),
                "failed_inserts": MetadataValue.int(
                    job_metrics.get("failed_inserts", 0)
                ),
            }
        )

    except Exception as e:
        logger.error(f"❌ System data processing failed: {e}")
        raise  # This will fail the step and the pipeline


@asset(
    group_name="energy_ingestion",
    description="Process energy PV data into energy.pvdata table",
    compute_kind="spark",
    deps=[energy_pvdata_files_discovered],
)
def energy_pvdata(
    context: AssetExecutionContext,
    config: EnergyDataConfig,
) -> MaterializeResult:
    """
    Process energy PV data files and insert into energy.pvdata table
    """
    logger = get_dagster_logger()

    start_time = time.time()

    try:
        logger.info(f"☀️ Starting energy PV data processing...")

        # Run PV data ingestion
        job_metrics = pvdata_main(
            namespace=config.namespace,
            table_name=config.pvdata_table,
            file_path_pattern=config.pvdata_pattern,
            limit=config.limit,
            spark_session=None,  # Let the function create its own session
        )

        execution_time = time.time() - start_time

        logger.info(
            f"✅ PV data processing completed: {job_metrics.get('records_inserted', 0)} records"
        )

        return MaterializeResult(
            metadata={
                "records_inserted": MetadataValue.int(
                    job_metrics.get("records_inserted", 0)
                ),
                "job_status": MetadataValue.text(
                    job_metrics.get("job_status", "unknown")
                ),
                "execution_time_seconds": MetadataValue.float(execution_time),
                "target_table": MetadataValue.text(
                    f"{config.namespace}.{config.pvdata_table}"
                ),
                "successful_inserts": MetadataValue.int(
                    job_metrics.get("successful_inserts", 0)
                ),
                "failed_inserts": MetadataValue.int(
                    job_metrics.get("failed_inserts", 0)
                ),
            }
        )

    except Exception as e:
        logger.error(f"❌ PV data processing failed: {e}")
        raise  # This will fail the step and the pipeline


@asset(
    group_name="energy_ingestion",
    description="Validate energy site data ingestion results",
    compute_kind="spark",
    deps=[energy_site_data],
)
def energy_site_validation(
    context: AssetExecutionContext,
    config: EnergyDataConfig,
) -> MaterializeResult:
    """Validate site data ingestion results"""
    logger = get_dagster_logger()

    # Get job metrics from site data asset
    site_metrics = context.instance.get_latest_materialization_event(
        AssetKey("energy_site_data")
    ).dagster_event.event_specific_data.materialization.metadata

    expected_records = site_metrics.get("records_inserted", MetadataValue.int(0)).value
    expected_files = site_metrics.get("files_discovered", MetadataValue.int(0)).value

    # Create Spark session for validation
    spark = create_spark_session(
        spark_version=SparkVersion.SPARK_CONNECT_3_5,
        app_name=f"{config.app_name_prefix}_site_validation",
        catalog="iceberg",
    )

    try:
        actual_count = (
            spark.sql(
                f"SELECT COUNT(*) as count FROM {config.namespace}.{config.site_table}"
            ).collect()[0]
        )["count"]

        validation_passed = actual_count == expected_records

        # FAIL THE PIPELINE IF VALIDATION FAILS
        if not validation_passed:
            error_msg = f"Site Validation Failed: expected {expected_records}, got {actual_count}"
            logger.error(f"❌ {error_msg}")
            raise Exception(error_msg)

        latest_load = (
            spark.sql(
                f"SELECT MAX(loaded_at) as latest_load FROM {config.namespace}.{config.site_table}"
            )
            .collect()[0]
            .latest_load
        )

        logger.info(f"🏗️ Site Validation: {actual_count}/{expected_records} (✅ PASSED)")

        return MaterializeResult(
            metadata={
                "validation_status": MetadataValue.text("passed"),
                "expected_records": MetadataValue.int(expected_records),
                "actual_records": MetadataValue.int(actual_count),
                "files_processed": MetadataValue.int(expected_files),
                "latest_load": MetadataValue.text(str(latest_load)),
                "table_name": MetadataValue.text(
                    f"{config.namespace}.{config.site_table}"
                ),
            }
        )
    except Exception as e:
        logger.error(f"❌ Site validation failed: {e}")
        raise
    finally:
        spark.stop()


@asset(
    group_name="energy_ingestion",
    description="Validate energy system data ingestion results",
    compute_kind="spark",
    deps=[energy_system_data],
)
def energy_system_validation(
    context: AssetExecutionContext,
    config: EnergyDataConfig,
) -> MaterializeResult:
    """Validate system data ingestion results"""
    logger = get_dagster_logger()

    # Get job metrics from system data asset
    system_metrics = context.instance.get_latest_materialization_event(
        AssetKey("energy_system_data")
    ).dagster_event.event_specific_data.materialization.metadata

    expected_records = system_metrics.get(
        "records_inserted", MetadataValue.int(0)
    ).value
    expected_files = system_metrics.get("files_discovered", MetadataValue.int(0)).value

    # Create Spark session for validation
    spark = create_spark_session(
        spark_version=SparkVersion.SPARK_CONNECT_3_5,
        app_name=f"{config.app_name_prefix}_system_validation",
        catalog="iceberg",
    )

    try:
        actual_count = (
            spark.sql(
                f"SELECT COUNT(*) as count FROM {config.namespace}.{config.system_table}"
            ).collect()[0]
        )["count"]

        validation_passed = actual_count == expected_records

        # FAIL THE PIPELINE IF VALIDATION FAILS
        if not validation_passed:
            error_msg = f"System Validation Failed: expected {expected_records}, got {actual_count}"
            logger.error(f"❌ {error_msg}")
            raise Exception(error_msg)

        latest_load = (
            spark.sql(
                f"SELECT MAX(loaded_at) as latest_load FROM {config.namespace}.{config.system_table}"
            )
            .collect()[0]
            .latest_load
        )

        logger.info(
            f"⚙️ System Validation: {actual_count}/{expected_records} (✅ PASSED)"
        )

        return MaterializeResult(
            metadata={
                "validation_status": MetadataValue.text("passed"),
                "expected_records": MetadataValue.int(expected_records),
                "actual_records": MetadataValue.int(actual_count),
                "files_processed": MetadataValue.int(expected_files),
                "latest_load": MetadataValue.text(str(latest_load)),
                "table_name": MetadataValue.text(
                    f"{config.namespace}.{config.system_table}"
                ),
            }
        )
    except Exception as e:
        logger.error(f"❌ System validation failed: {e}")
        raise
    finally:
        spark.stop()


@asset(
    group_name="energy_ingestion",
    description="Validate energy PV data ingestion results",
    compute_kind="spark",
    deps=[energy_pvdata],
)
def energy_pvdata_validation(
    context: AssetExecutionContext,
    config: EnergyDataConfig,
) -> MaterializeResult:
    """Validate PV data ingestion results"""
    logger = get_dagster_logger()

    # Get job metrics from pvdata asset
    pvdata_metrics = context.instance.get_latest_materialization_event(
        AssetKey("energy_pvdata")
    ).dagster_event.event_specific_data.materialization.metadata

    expected_records = pvdata_metrics.get(
        "records_inserted", MetadataValue.int(0)
    ).value
    expected_files = pvdata_metrics.get("files_discovered", MetadataValue.int(0)).value

    # Create Spark session for validation
    spark = create_spark_session(
        spark_version=SparkVersion.SPARK_CONNECT_3_5,
        app_name=f"{config.app_name_prefix}_pvdata_validation",
        catalog="iceberg",
    )

    try:
        actual_count = (
            spark.sql(
                f"SELECT COUNT(*) as count FROM {config.namespace}.{config.pvdata_table}"
            ).collect()[0]
        )["count"]

        validation_passed = actual_count == expected_records

        # FAIL THE PIPELINE IF VALIDATION FAILS
        if not validation_passed:
            error_msg = f"PV Data Validation Failed: expected {expected_records}, got {actual_count}"
            logger.error(f"❌ {error_msg}")
            raise Exception(error_msg)

        latest_load = (
            spark.sql(
                f"SELECT MAX(loaded_at) as latest_load FROM {config.namespace}.{config.pvdata_table}"
            )
            .collect()[0]
            .latest_load
        )

        logger.info(
            f"☀️ PV Data Validation: {actual_count}/{expected_records} (✅ PASSED)"
        )

        return MaterializeResult(
            metadata={
                "validation_status": MetadataValue.text("passed"),
                "expected_records": MetadataValue.int(expected_records),
                "actual_records": MetadataValue.int(actual_count),
                "files_processed": MetadataValue.int(expected_files),
                "latest_load": MetadataValue.text(str(latest_load)),
                "table_name": MetadataValue.text(
                    f"{config.namespace}.{config.pvdata_table}"
                ),
            }
        )
    except Exception as e:
        logger.error(f"❌ PV data validation failed: {e}")
        raise
    finally:
        spark.stop()


@asset(
    group_name="energy_ingestion",
    description="Overall energy pipeline summary and health check",
    compute_kind="summary",
    deps=[energy_site_validation, energy_system_validation, energy_pvdata_validation],
)
def energy_pipeline_summary(
    context: AssetExecutionContext,
    config: EnergyDataConfig,
) -> MaterializeResult:
    """Final pipeline summary combining all validation results"""
    logger = get_dagster_logger()

    # Get validation results from each validation asset
    site_validation = context.instance.get_latest_materialization_event(
        AssetKey("energy_site_validation")
    ).dagster_event.event_specific_data.materialization.metadata

    system_validation = context.instance.get_latest_materialization_event(
        AssetKey("energy_system_validation")
    ).dagster_event.event_specific_data.materialization.metadata

    # pvdata_validation = context.instance.get_latest_materialization_event(
    #     AssetKey("energy_pvdata_validation")
    # ).dagster_event.event_specific_data.materialization.metadata

    # Extract validation statuses
    site_passed = site_validation.get("validation_status").value == "passed"
    system_passed = system_validation.get("validation_status").value == "passed"
    # pvdata_passed = pvdata_validation.get("validation_status").value == "passed"

    # overall_passed = site_passed and system_passed and pvdata_passed

    # Extract totals
    total_records = (
        site_validation.get("actual_records").value
        + system_validation.get("actual_records").value
        # + pvdata_validation.get("actual_records").value
    )

    total_files = (
        site_validation.get("files_processed").value
        + system_validation.get("files_processed").value
        # + pvdata_validation.get("files_processed").value
    )

    logger.info(f"📊 Energy Pipeline Summary:")
    logger.info(f"   Site: {'✅' if site_passed else '❌'}")
    logger.info(f"   System: {'✅' if system_passed else '❌'}")
    logger.info(f"   PV Data: {'✅' if pvdata_passed else '❌'}")
    logger.info(f"   Overall: {'✅ PASSED' if overall_passed else '❌ FAILED'}")
    logger.info(f"   Total Records: {total_records:,}")
    logger.info(f"   Total Files: {total_files}")

    return MaterializeResult(
        metadata={
            "pipeline_status": MetadataValue.text(
                "passed" if overall_passed else "failed"
            ),
            "site_validation": MetadataValue.bool(site_passed),
            "system_validation": MetadataValue.bool(system_passed),
            "pvdata_validation": MetadataValue.bool(pvdata_passed),
            "total_records": MetadataValue.int(total_records),
            "total_files": MetadataValue.int(total_files),
            "pipeline_health": MetadataValue.text(
                "healthy" if overall_passed else "unhealthy"
            ),
        }
    )


# Update asset list
energy_ingestion_assets = [
    energy_site_files_discovered,
    energy_system_files_discovered,
    # energy_pvdata_files_discovered,
    energy_site_data,
    energy_system_data,
    # energy_pvdata,
    energy_site_validation,
    energy_system_validation,
    # energy_pvdata_validation,
    energy_pipeline_summary,
]
