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
    Output,
)

from src.legal.ingest_docs_content import process_content_files
from src.legal.ingest_docs_metadata import process_metadata_files
from src.utils.session import create_spark_session, SparkVersion
from src.utils.ingest import (
    count_files,
    load_validation,
    check_table_exists,
    insert_records,
    calculate_job_metrics,
    InsertMode,
    read_files,
)
from src.utils.logger import Logger, generate_job_id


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
    description="Discover and list legal document content files for processing",
    compute_kind="spark",
)
def legal_files_content(
    context: AssetExecutionContext,
    config: LegalDocsConfig,
) -> MaterializeResult:

    logger = get_dagster_logger()
    start_time = time.time()
    try:

        spark = create_spark_session(
            spark_version=SparkVersion.SPARK_CONNECT_3_5,
            app_name=f"{config.app_name_prefix}_content_discovery",
            catalog="iceberg",
        )
        job_id = generate_job_id("legal_docs_content")
        with Logger(
            spark=spark,
            app_name="legal_docs_content",
            job_id=job_id,
        ) as pylogger:

            content_count = count_files(
                spark,
                config.content_pattern,
                logger=pylogger,
                limit=None,
            )
            execution_time = time.time() - start_time
            logger.info(
                f"✅ Discovered {content_count} content files in {execution_time:.2f}s"
            )
        return MaterializeResult(
            metadata={
                "content_files_count": MetadataValue.int(content_count),
                "content_pattern": MetadataValue.text(config.content_pattern),
                "execution_time_seconds": MetadataValue.float(execution_time),
                "job_id": job_id,
            }
        )
    finally:
        spark.stop()


@asset(
    group_name="legal_ingestion",
    description="Process legal document content files into DataFrame",
    compute_kind="spark",
    deps=[legal_files_content],
)
def legal_docs_content_processed(
    context: AssetExecutionContext,
    config: LegalDocsConfig,
    legal_files_content,
) -> Output:

    logger = get_dagster_logger()
    job_id = legal_files_content.metadata["job_id"]
    extraction_rules = {
        "document_type": r"s3a:\/\/raw\/docs\/legal\/[^\/]+\/([^\/]+)\/",
        "document_id": r"\/([^\/]+?)(?:\.[^.]*)?$",
        "year": r"s3a:\/\/raw\/docs\/legal\/(\d{4})\d{4}\/",
        "month": r"s3a:\/\/raw\/docs\/legal\/\d{4}(\d{2})\d{2}\/",
        "day": r"s3a:\/\/raw\/docs\/legal\/\d{6}(\d{2})\/",
    }
    try:
        spark = create_spark_session(
            spark_version=SparkVersion.SPARK_CONNECT_3_5,
            app_name=f"{config.app_name_prefix}_content_processing",
            catalog="iceberg",
        )
        with Logger(
            spark=spark, app_name="legal_docs_content", job_id=job_id
        ) as pylogger:
            content_df = read_files(
                spark=spark,
                file_paths=config.content_pattern,
                mode="text",
                extraction_rules=extraction_rules,
                logger=pylogger,
            )
            processed_df = process_content_files(content_df, job_id, pylogger)
            record_count = processed_df.count()
            logger.info(f"✅ Processed {record_count} content records")
            # Optionally, persist DataFrame to disk and return path if too large for memory
            return Output(
                processed_df,
                metadata={"records_processed": record_count, "job_id": job_id},
            )
    finally:
        spark.stop()


@asset(
    group_name="legal_ingestion",
    description="Insert processed legal document content into Iceberg",
    compute_kind="spark",
    deps=[legal_docs_content_processed],
)
def legal_docs_content_inserted(
    context: AssetExecutionContext,
    config: LegalDocsConfig,
    legal_docs_content_processed,
) -> MaterializeResult:

    logger = get_dagster_logger()
    job_id = legal_docs_content_processed.metadata["job_id"]
    try:
        spark = create_spark_session(
            spark_version=SparkVersion.SPARK_CONNECT_3_5,
            app_name=f"{config.app_name_prefix}_content_insert",
            catalog="iceberg",
        )
        with Logger(
            spark=spark, app_name="legal_docs_content", job_id=job_id
        ) as pylogger:
            check_table_exists(spark, config.namespace, config.content_table, pylogger)
            insert_results = insert_records(
                namespace=config.namespace,
                table_name=config.content_table,
                data=legal_docs_content_processed.value,
                logger=pylogger,
                mode=InsertMode.OVERWRITE,
            )
            job_metrics = calculate_job_metrics(
                insert_results=insert_results,
                job_start_time=time.time(),
                logger=pylogger,
                files_count=legal_docs_content_processed.metadata.get(
                    "records_processed", 0
                ),
                records_count=legal_docs_content_processed.metadata.get(
                    "records_processed", 0
                ),
            )
            logger.info(
                f"✅ Inserted {job_metrics['records_inserted']} records into {config.content_table}"
            )
            return MaterializeResult(metadata=job_metrics)
    finally:
        spark.stop()


@asset(
    group_name="legal_ingestion",
    description="Validate legal document content ingestion",
    compute_kind="spark",
    deps=[legal_docs_content_inserted],
)
def legal_docs_content_validation(
    context: AssetExecutionContext,
    config: LegalDocsConfig,
    legal_docs_content_inserted,
) -> MaterializeResult:
    logger = get_dagster_logger()
    job_id = legal_docs_content_inserted.metadata["job_id"]
    expected_count = legal_docs_content_inserted.metadata.get("records_inserted", 0)
    try:
        spark = create_spark_session(
            spark_version=SparkVersion.SPARK_CONNECT_3_5,
            app_name=f"{config.app_name_prefix}_content_validation",
            catalog="iceberg",
        )
        with Logger(
            spark=spark, app_name="legal_docs_content", job_id=job_id
        ) as pylogger:
            valid = load_validation(
                spark,
                config.namespace,
                config.content_table,
                expected_count,
                pylogger,
            )
            logger.info(f"✅ Validation status: {'passed' if valid else 'failed'}")
            return MaterializeResult(
                metadata={
                    "validation_status": MetadataValue.text(
                        "passed" if valid else "failed"
                    ),
                    "expected_records": MetadataValue.int(expected_count),
                }
            )
    finally:
        spark.stop()


@asset(
    group_name="legal_ingestion",
    description="Discover and list legal document metadata files for processing",
    compute_kind="spark",
)
def legal_files_metadata(
    context: AssetExecutionContext,
    config: LegalDocsConfig,
) -> MaterializeResult:
    logger = get_dagster_logger()
    start_time = time.time()
    spark = create_spark_session(
        spark_version=SparkVersion.SPARK_CONNECT_3_5,
        app_name=f"{config.app_name_prefix}_metadata_discovery",
        catalog="iceberg",
    )
    try:
        job_id = generate_job_id("legal_docs_metadata")
        with Logger(
            spark=spark, app_name="legal_docs_metadata", job_id=job_id
        ) as pylogger:
            metadata_count = count_files(
                spark,
                config.metadata_pattern,
                logger=pylogger,
                limit=None,
            )
            execution_time = time.time() - start_time
            logger.info(
                f"✅ Discovered {metadata_count} metadata files in {execution_time:.2f}s"
            )
            return MaterializeResult(
                metadata={
                    "metadata_files_count": MetadataValue.int(metadata_count),
                    "metadata_pattern": MetadataValue.text(config.metadata_pattern),
                    "execution_time_seconds": MetadataValue.float(execution_time),
                    "job_id": job_id,
                }
            )
    finally:
        spark.stop()


@asset(
    group_name="legal_ingestion",
    description="Process legal document metadata files into DataFrame",
    compute_kind="spark",
    deps=[legal_files_metadata],
)
def legal_docs_metadata_processed(
    context: AssetExecutionContext,
    config: LegalDocsConfig,
    legal_files_metadata,
) -> Output:
    logger = get_dagster_logger()
    job_id = legal_files_metadata.metadata["job_id"]
    extraction_rules = {
        "document_type": r"s3a:\/\/raw\/docs\/legal\/[^\/]+\/([^\/]+)\/",
        "document_id": r"\/([^\/]+?)(?:\.[^.]*)?$",
        "year": r"s3a:\/\/raw\/docs\/legal\/(\d{4})\d{4}\/",
        "month": r"s3a:\/\/raw\/docs\/legal\/\d{4}(\d{2})\d{2}\/",
        "day": r"s3a:\/\/raw\/docs\/legal\/\d{6}(\d{2})\/",
    }
    try:
        spark = create_spark_session(
            spark_version=SparkVersion.SPARK_CONNECT_3_5,
            app_name=f"{config.app_name_prefix}_metadata_processing",
            catalog="iceberg",
        )
        with Logger(
            spark=spark, app_name="legal_docs_metadata", job_id=job_id
        ) as pylogger:
            metadata_df = read_files(
                spark=spark,
                file_paths=config.metadata_pattern,
                mode="text",
                extraction_rules=extraction_rules,
                logger=pylogger,
            )
            processed_df = process_metadata_files(metadata_df, job_id, pylogger)
            record_count = processed_df.count()
            logger.info(f"✅ Processed {record_count} metadata records")
            return Output(
                processed_df,
                metadata={"records_processed": record_count, "job_id": job_id},
            )
    finally:
        spark.stop()


@asset(
    group_name="legal_ingestion",
    description="Insert processed legal document metadata into Iceberg",
    compute_kind="spark",
    deps=[legal_docs_metadata_processed],
)
def legal_docs_metadata_inserted(
    context: AssetExecutionContext,
    config: LegalDocsConfig,
    legal_docs_metadata_processed,
) -> MaterializeResult:
    logger = get_dagster_logger()
    job_id = legal_docs_metadata_processed.metadata["job_id"]
    try:
        spark = create_spark_session(
            spark_version=SparkVersion.SPARK_CONNECT_3_5,
            app_name=f"{config.app_name_prefix}_metadata_insert",
            catalog="iceberg",
        )
        with Logger(
            spark=spark, app_name="legal_docs_metadata", job_id=job_id
        ) as pylogger:
            check_table_exists(spark, config.namespace, config.metadata_table, pylogger)
            insert_results = insert_records(
                namespace=config.namespace,
                table_name=config.metadata_table,
                data=legal_docs_metadata_processed.value,
                logger=pylogger,
                mode=InsertMode.OVERWRITE,
            )
            job_metrics = calculate_job_metrics(
                insert_results=insert_results,
                job_start_time=time.time(),
                logger=pylogger,
                files_count=legal_docs_metadata_processed.metadata.get(
                    "records_processed", 0
                ),
                records_count=legal_docs_metadata_processed.metadata.get(
                    "records_processed", 0
                ),
            )
            logger.info(
                f"✅ Inserted {job_metrics['records_inserted']} records into {config.metadata_table}"
            )
            return MaterializeResult(metadata={**job_metrics, "job_id": job_id})
    finally:
        spark.stop()


@asset(
    group_name="legal_ingestion",
    description="Validate legal document metadata ingestion",
    compute_kind="spark",
    deps=[legal_docs_metadata_inserted],
)
def legal_docs_metadata_validation(
    context: AssetExecutionContext,
    config: LegalDocsConfig,
    legal_docs_metadata_inserted,
) -> MaterializeResult:
    logger = get_dagster_logger()
    job_id = legal_docs_metadata_inserted.metadata["job_id"]
    expected_count = legal_docs_metadata_inserted.metadata.get("records_inserted", 0)
    try:
        spark = create_spark_session(
            spark_version=SparkVersion.SPARK_CONNECT_3_5,
            app_name=f"{config.app_name_prefix}_metadata_validation",
            catalog="iceberg",
        )
        with Logger(
            spark=spark, app_name="legal_docs_metadata", job_id=job_id
        ) as pylogger:
            valid = load_validation(
                spark,
                config.namespace,
                config.metadata_table,
                expected_count,
                pylogger,
            )
            logger.info(f"✅ Validation status: {'passed' if valid else 'failed'}")
            return MaterializeResult(
                metadata={
                    "validation_status": MetadataValue.text(
                        "passed" if valid else "failed"
                    ),
                    "expected_records": MetadataValue.int(expected_count),
                    "job_id": job_id,
                }
            )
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
    start_time = time.time()

    try:
        logger.info(f"📊 Generating legal pipeline summary...")

        # Get validation results from each validation asset
        content_event = context.instance.get_latest_materialization_event(
            AssetKey("legal_docs_content_validation")
        )
        metadata_event = context.instance.get_latest_materialization_event(
            AssetKey("legal_docs_metadata_validation")
        )

        if not content_event or not metadata_event:
            raise Exception("Missing validation events for pipeline summary")

        content_validation = (
            content_event.dagster_event.event_specific_data.materialization.metadata
        )
        metadata_validation = (
            metadata_event.dagster_event.event_specific_data.materialization.metadata
        )

        # Extract validation statuses
        content_passed = (
            content_validation.get(
                "validation_status", MetadataValue.text("failed")
            ).value
            == "passed"
        )
        metadata_passed = (
            metadata_validation.get(
                "validation_status", MetadataValue.text("failed")
            ).value
            == "passed"
        )

        # Extract document counts for consistency check
        content_documents = content_validation.get(
            "unique_documents", MetadataValue.int(0)
        ).value
        metadata_documents = metadata_validation.get(
            "unique_documents", MetadataValue.int(0)
        ).value
        data_consistency = content_documents == metadata_documents

        # Overall pipeline health
        overall_passed = content_passed and metadata_passed and data_consistency

        # Extract totals
        total_records = (
            content_validation.get("actual_records", MetadataValue.int(0)).value
            + metadata_validation.get("actual_records", MetadataValue.int(0)).value
        )

        # Determine status
        consistency_status = "consistent" if data_consistency else "inconsistent"
        pipeline_health = "healthy" if overall_passed else "unhealthy"
        pipeline_status = "passed" if overall_passed else "failed"

        execution_time = time.time() - start_time

        # Log summary
        logger.info(f"📊 Legal Pipeline Summary:")
        logger.info(f"   Content validation: {'✅' if content_passed else '❌'}")
        logger.info(f"   Metadata validation: {'✅' if metadata_passed else '❌'}")
        logger.info(
            f"   Data consistency: {'✅' if data_consistency else '❌'} ({content_documents} vs {metadata_documents} documents)"
        )
        logger.info(
            f"   Overall status: {'✅ PASSED' if overall_passed else '❌ FAILED'}"
        )
        logger.info(f"   Total records: {total_records:,}")

        # Fail pipeline if there are issues
        if not overall_passed:
            issues = []
            if not content_passed:
                issues.append("content validation failed")
            if not metadata_passed:
                issues.append("metadata validation failed")
            if not data_consistency:
                issues.append(
                    f"data inconsistency: {content_documents} content docs vs {metadata_documents} metadata docs"
                )

            error_msg = f"Legal pipeline failed: {', '.join(issues)}"
            logger.error(f"❌ {error_msg}")
            raise Exception(error_msg)

        return MaterializeResult(
            metadata={
                "pipeline_status": MetadataValue.text(pipeline_status),
                "pipeline_health": MetadataValue.text(pipeline_health),
                "content_validation": MetadataValue.bool(content_passed),
                "metadata_validation": MetadataValue.bool(metadata_passed),
                "data_consistency": MetadataValue.text(consistency_status),
                "content_documents": MetadataValue.int(content_documents),
                "metadata_documents": MetadataValue.int(metadata_documents),
                "total_records": MetadataValue.int(total_records),
                "execution_time_seconds": MetadataValue.float(execution_time),
                "content_table": MetadataValue.text(
                    f"{config.namespace}.{config.content_table}"
                ),
                "metadata_table": MetadataValue.text(
                    f"{config.namespace}.{config.metadata_table}"
                ),
                "job_id": generate_job_id("legal_pipeline_summary"),
            }
        )

    except Exception as e:
        logger.error(f"❌ Pipeline summary failed: {e}")
        raise


# Export assets
legal_ingestion_assets = [
    legal_files_content,
    legal_docs_content_processed,
    legal_docs_content_inserted,
    legal_docs_content_validation,
    legal_files_metadata,
    legal_docs_metadata_processed,
    legal_docs_metadata_inserted,
    legal_docs_metadata_validation,
    legal_pipeline_summary,
]
