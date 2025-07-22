#!/usr/bin/env python3
"""
Dagster Assets for Legal Documents Ingestion Pipeline
Orchestrates content and metadata processing with proper dependencies
"""

import time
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

from src.legal.ingest_docs import main as content_main
from src.legal.ingest_docs_metadata import main as metadata_main
from src.utils.session import create_spark_session, SparkVersion


class LegalDocsConfig(Config):
    """Configuration for legal documents ingestion"""

    # File path patterns
    content_pattern: str = "s3a://raw/docs/legal/**/**/content/*.txt"
    metadata_pattern: str = "s3a://raw/docs/legal/**/**/metadata/*.json"

    # Database configuration
    namespace: str = "legal"
    content_table: str = "docs"
    metadata_table: str = "docs_metadata"

    # Processing limits
    limit: Optional[int] = None  # No limit by default

    # Spark configuration
    app_name_prefix: str = "dagster_legal_ingestion"


@asset(
    group_name="legal_ingestion",
    description="Discover and list legal document files for processing",
    compute_kind="spark",
)
def legal_files_discovered(
    context: AssetExecutionContext,
    config: LegalDocsConfig,
) -> MaterializeResult:
    """
    Discover legal document files (both content and metadata) available for processing
    """
    logger = get_dagster_logger()

    # Create Spark session for file discovery
    spark = create_spark_session(
        spark_version=SparkVersion.SPARK_CONNECT_3_5,
        app_name=f"{config.app_name_prefix}_discovery",
        catalog="iceberg",
    )

    try:
        # List content files
        content_files_df = spark.read.format("binaryFile").load(config.content_pattern)
        content_count = int(content_files_df.count())

        # List metadata files
        metadata_files_df = spark.read.format("binaryFile").load(
            config.metadata_pattern
        )
        metadata_count = int(metadata_files_df.count())

        total_files = int(content_count + metadata_count)

        logger.info(
            f"📁 Discovered {content_count} content files and {metadata_count} metadata files"
        )

        return MaterializeResult(
            metadata={
                "content_files_count": MetadataValue.int(content_count),
                "metadata_files_count": MetadataValue.int(metadata_count),
                "total_files_count": MetadataValue.int(total_files),
                "content_pattern": MetadataValue.text(config.content_pattern),
                "metadata_pattern": MetadataValue.text(config.metadata_pattern),
            }
        )
    except Exception as e:
        logger.error(f"❌ Legal files discovery failed: {e}")
        raise

    finally:
        spark.stop()


@asset(
    group_name="legal_ingestion",
    description="Process legal document content files into legal.docs table",
    compute_kind="spark",
    deps=[legal_files_discovered],
)
def legal_docs_content(
    context: AssetExecutionContext,
    config: LegalDocsConfig,
) -> MaterializeResult:
    """
    Process legal document content files and insert into legal.docs table
    """
    logger = get_dagster_logger()

    start_time = time.time()

    try:
        logger.info(f"📄 Starting legal documents content processing...")

        job_metrics = content_main(
            namespace=config.namespace,
            table_name=config.content_table,
            file_path_pattern=config.content_pattern,
            limit=config.limit,
            spark_session=None,  # Let the function create its own session
        )

        execution_time = time.time() - start_time

        logger.info(
            f"✅ Content processing completed: {job_metrics.get('records_inserted', 0)} records"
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
                    f"{config.namespace}.{config.content_table}"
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
        logger.error(f"❌ Content processing failed: {e}")
        raise  # This will fail the step and the pipeline


@asset(
    group_name="legal_ingestion",
    description="Process legal document metadata files into legal.docs_metadata table",
    compute_kind="spark",
    deps=[legal_files_discovered],
)
def legal_docs_metadata(
    context: AssetExecutionContext,
    config: LegalDocsConfig,
) -> MaterializeResult:
    """
    Process legal document metadata files and insert into legal.docs_metadata table
    """
    logger = get_dagster_logger()

    start_time = time.time()

    try:
        logger.info(f"📋 Starting legal documents metadata processing...")

        # Run metadata ingestion
        job_metrics = metadata_main(
            namespace=config.namespace,
            table_name=config.metadata_table,
            file_path_pattern=config.metadata_pattern,
            limit=config.limit,
            spark_session=None,  # Let the function create its own session
        )

        execution_time = time.time() - start_time

        logger.info(
            f"✅ Metadata processing completed: {job_metrics.get('records_inserted', 0)} records"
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
                    f"{config.namespace}.{config.metadata_table}"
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
        logger.error(f"❌ Metadata processing failed: {e}")
        raise  # This will fail the step and the pipeline


@asset(
    group_name="legal_ingestion",
    description="Validate legal documents content ingestion results",
    compute_kind="spark",
    deps=[legal_docs_content],
)
def legal_docs_content_validation(
    context: AssetExecutionContext,
    config: LegalDocsConfig,
) -> MaterializeResult:
    """Validate content data ingestion results"""
    logger = get_dagster_logger()

    # Get job metrics from content data asset
    content_metrics = context.instance.get_latest_materialization_event(
        AssetKey("legal_docs_content")
    ).dagster_event.event_specific_data.materialization.metadata

    expected_records = content_metrics.get(
        "records_inserted", MetadataValue.int(0)
    ).value
    expected_files = content_metrics.get("files_discovered", MetadataValue.int(0)).value

    # Create Spark session for validation
    spark = create_spark_session(
        spark_version=SparkVersion.SPARK_CONNECT_3_5,
        app_name=f"{config.app_name_prefix}_content_validation",
        catalog="iceberg",
    )

    try:
        actual_count = (
            spark.sql(
                f"SELECT COUNT(*) as count FROM {config.namespace}.{config.content_table}"
            ).collect()[0]
        )["count"]

        validation_passed = actual_count == expected_records

        # FAIL THE PIPELINE IF VALIDATION FAILS
        if not validation_passed:
            error_msg = f"Content Validation Failed: expected {expected_records}, got {actual_count}"
            logger.error(f"❌ {error_msg}")
            raise Exception(error_msg)

        latest_load = (
            spark.sql(
                f"SELECT MAX(loaded_at) as latest_load FROM {config.namespace}.{config.content_table}"
            )
            .collect()[0]
            .latest_load
        )

        # Get unique document count for data consistency check
        unique_documents = spark.sql(
            f"SELECT COUNT(DISTINCT document_id) as count FROM {config.namespace}.{config.content_table}"
        ).collect()[0]["count"]

        logger.info(
            f"📄 Content Validation: {actual_count}/{expected_records} (✅ PASSED)"
        )

        return MaterializeResult(
            metadata={
                "validation_status": MetadataValue.text("passed"),
                "expected_records": MetadataValue.int(expected_records),
                "actual_records": MetadataValue.int(actual_count),
                "unique_documents": MetadataValue.int(unique_documents),
                "files_processed": MetadataValue.int(expected_files),
                "latest_load": MetadataValue.text(str(latest_load)),
                "table_name": MetadataValue.text(
                    f"{config.namespace}.{config.content_table}"
                ),
            }
        )
    except Exception as e:
        logger.error(f"❌ Content validation failed: {e}")
        raise
    finally:
        spark.stop()


@asset(
    group_name="legal_ingestion",
    description="Validate legal documents metadata ingestion results",
    compute_kind="spark",
    deps=[legal_docs_metadata],
)
def legal_docs_metadata_validation(
    context: AssetExecutionContext,
    config: LegalDocsConfig,
) -> MaterializeResult:
    """Validate metadata ingestion results"""
    logger = get_dagster_logger()

    # Get job metrics from metadata asset
    metadata_metrics = context.instance.get_latest_materialization_event(
        AssetKey("legal_docs_metadata")
    ).dagster_event.event_specific_data.materialization.metadata

    expected_records = metadata_metrics.get(
        "records_inserted", MetadataValue.int(0)
    ).value
    expected_files = metadata_metrics.get(
        "files_discovered", MetadataValue.int(0)
    ).value

    # Create Spark session for validation
    spark = create_spark_session(
        spark_version=SparkVersion.SPARK_CONNECT_3_5,
        app_name=f"{config.app_name_prefix}_metadata_validation",
        catalog="iceberg",
    )

    try:
        actual_count = spark.sql(
            f"SELECT COUNT(*) as count FROM {config.namespace}.{config.metadata_table}"
        ).collect()[0]["count"]

        validation_passed = actual_count == expected_records

        # FAIL THE PIPELINE IF VALIDATION FAILS
        if not validation_passed:
            error_msg = f"Metadata Validation Failed: expected {expected_records}, got {actual_count}"
            logger.error(f"❌ {error_msg}")
            raise Exception(error_msg)

        latest_load = (
            spark.sql(
                f"SELECT MAX(loaded_at) as latest_load FROM {config.namespace}.{config.metadata_table}"
            )
            .collect()[0]
            .latest_load
        )

        # Get unique document count for data consistency check
        unique_documents = (
            spark.sql(
                f"SELECT COUNT(DISTINCT document_id) as count FROM {config.namespace}.{config.metadata_table}"
            ).collect()[0]
        )["count"]

        logger.info(
            f"📋 Metadata Validation: {actual_count}/{expected_records} (✅ PASSED)"
        )

        return MaterializeResult(
            metadata={
                "validation_status": MetadataValue.text("passed"),
                "expected_records": MetadataValue.int(expected_records),
                "actual_records": MetadataValue.int(actual_count),
                "unique_documents": MetadataValue.int(unique_documents),
                "files_processed": MetadataValue.int(expected_files),
                "latest_load": MetadataValue.text(str(latest_load)),
                "table_name": MetadataValue.text(
                    f"{config.namespace}.{config.metadata_table}"
                ),
            }
        )
    except Exception as e:
        logger.error(f"❌ Metadata validation failed: {e}")
        raise
    finally:
        spark.stop()


@asset(
    group_name="legal_ingestion",
    description="Overall legal pipeline summary and data consistency check",
    compute_kind="summary",
    deps=[legal_docs_content_validation, legal_docs_metadata_validation],
)
def legal_pipeline_summary(
    context: AssetExecutionContext,
    config: LegalDocsConfig,
) -> MaterializeResult:
    """Final pipeline summary with cross-table data consistency validation"""
    logger = get_dagster_logger()

    # Get validation results from each validation asset
    content_validation = context.instance.get_latest_materialization_event(
        AssetKey("legal_docs_content_validation")
    ).dagster_event.event_specific_data.materialization.metadata

    metadata_validation = context.instance.get_latest_materialization_event(
        AssetKey("legal_docs_metadata_validation")
    ).dagster_event.event_specific_data.materialization.metadata

    # Extract validation statuses
    content_passed = content_validation.get("validation_status").value == "passed"
    metadata_passed = metadata_validation.get("validation_status").value == "passed"

    # Extract document counts for consistency check
    content_documents = content_validation.get("unique_documents").value
    metadata_documents = metadata_validation.get("unique_documents").value
    data_consistency = content_documents == metadata_documents

    # FAIL THE PIPELINE IF DATA CONSISTENCY CHECK FAILS
    if not data_consistency:
        error_msg = f"Data Consistency Check Failed: content has {content_documents} documents, metadata has {metadata_documents} documents"
        logger.error(f"❌ {error_msg}")
        raise Exception(error_msg)

    overall_passed = content_passed and metadata_passed and data_consistency

    # Extract totals
    total_records = (
        content_validation.get("actual_records").value
        + metadata_validation.get("actual_records").value
    )

    total_files = (
        content_validation.get("files_processed").value
        + metadata_validation.get("files_processed").value
    )

    # Determine consistency status
    consistency_status = "consistent" if data_consistency else "inconsistent"
    pipeline_health = "healthy" if overall_passed else "unhealthy"

    logger.info(f"📊 Legal Pipeline Summary:")
    logger.info(f"   Content: {'✅' if content_passed else '❌'}")
    logger.info(f"   Metadata: {'✅' if metadata_passed else '❌'}")
    logger.info(
        f"   Data Consistency: {'✅' if data_consistency else '❌'} ({content_documents} vs {metadata_documents} documents)"
    )
    logger.info(f"   Overall: {'✅ PASSED' if overall_passed else '❌ FAILED'}")
    logger.info(f"   Total Records: {total_records:,}")
    logger.info(f"   Total Files: {total_files}")

    return MaterializeResult(
        metadata={
            "pipeline_status": MetadataValue.text(
                "passed" if overall_passed else "failed"
            ),
            "content_validation": MetadataValue.bool(content_passed),
            "metadata_validation": MetadataValue.bool(metadata_passed),
            "data_consistency": MetadataValue.text(consistency_status),
            "content_documents": MetadataValue.int(content_documents),
            "metadata_documents": MetadataValue.int(metadata_documents),
            "total_records": MetadataValue.int(total_records),
            "total_files": MetadataValue.int(total_files),
            "pipeline_health": MetadataValue.text(pipeline_health),
            "content_table": MetadataValue.text(
                f"{config.namespace}.{config.content_table}"
            ),
            "metadata_table": MetadataValue.text(
                f"{config.namespace}.{config.metadata_table}"
            ),
        }
    )


# Update asset list
legal_ingestion_assets = [
    legal_files_discovered,
    legal_docs_content,
    legal_docs_metadata,
    legal_docs_content_validation,
    legal_docs_metadata_validation,
    legal_pipeline_summary,
]
