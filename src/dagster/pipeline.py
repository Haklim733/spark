#!/usr/bin/env python3
"""
Generic Dagster Assets for Pipeline Pattern
Provides decomposable assets that work with the generic pipeline structure
"""
import time
from typing import Optional, Dict, Type

from dagster import (
    asset,
    AssetExecutionContext,
    Config,
    MaterializeResult,
    MetadataValue,
    get_dagster_logger,
    Output,
)

from src.utils.session import create_spark_session, SparkVersion
from src.utils.pipeline import PipelineConfig, MemoryAwareELTPipeline, DataTransformer
from src.utils.logger import generate_job_id
from src.utils.metrics import (
    Operation,
    OperationMetric,
    OperationStatus,
    ErrorCode,
)


def safe_int(value) -> int:
    """Safely convert value to Python int, handling numpy types"""
    if hasattr(value, 'item'):  # numpy scalar
        return int(value.item())
    return int(value)


def safe_float(value) -> float:
    """Safely convert value to Python float, handling numpy types"""
    if hasattr(value, 'item'):  # numpy scalar
        return float(value.item())
    return float(value)


class PipelineAssetConfig(Config):
    """Base configuration for pipeline assets"""

    # File path patterns
    file_path_pattern: str

    # Database configuration
    namespace: str
    table_name: str

    # Processing configuration
    temp_storage_path: Optional[str] = None
    worker_memory_mb: int = 700
    memory_safety_factor: float = 0.6
    processing_overhead_factor: float = 3.0

    # File processing mode
    mode: str = "json"  # or "text", "parquet"

    # Extraction rules for metadata extraction from file paths
    extraction_rules: Optional[Dict[str, str]] = None

    # Spark configuration
    app_name_prefix: str = "dagster_pipeline"


class GenericPipelineAssets:
    """
    Generic Dagster assets factory for pipeline pattern
    Creates decomposable assets for any data transformer
    """

    def __init__(self, transformer_class: Type[DataTransformer], group_name: str):
        self.transformer_class = transformer_class
        self.group_name = group_name

    def create_discovery_asset(self, asset_name: str):
        """Create file discovery asset"""

        @asset(
            name=asset_name,
            group_name=self.group_name,
            description=f"Discover and list {asset_name} files for processing",
            compute_kind="spark",
        )
        def discovery_asset(
            context: AssetExecutionContext,
            config: PipelineAssetConfig,
        ) -> MaterializeResult:
            logger = get_dagster_logger()
            start_time = time.time()

            try:
                spark = create_spark_session(
                    spark_version=SparkVersion.SPARK_CONNECT_3_5,
                    app_name=f"{config.app_name_prefix}_{asset_name}_discovery",
                    catalog="iceberg",
                )

                job_id = generate_job_id(asset_name)

                # Create pipeline config and instance
                pipeline_config = PipelineConfig(
                    namespace=config.namespace,
                    table_name=config.table_name,
                    file_path_pattern=config.file_path_pattern,
                    app_name=f"{config.app_name_prefix}_{asset_name}",
                    batch_id=time.strftime("%Y%m%d"),
                    temp_storage_path=config.temp_storage_path,
                    worker_memory_mb=config.worker_memory_mb,
                    memory_safety_factor=config.memory_safety_factor,
                    processing_overhead_factor=config.processing_overhead_factor,
                    extraction_rules=config.extraction_rules,
                    mode=config.mode,
                )

                transformer = self.transformer_class()
                pipeline = MemoryAwareELTPipeline(pipeline_config, transformer)

                # Use decomposable discovery method
                discovery_result = pipeline.discover_files_only(spark)

                execution_time = time.time() - start_time
                logger.info(
                    f"✅ Discovered {discovery_result['total_files']} files in {execution_time:.2f}s"
                )

                return MaterializeResult(
                    metadata={
                        "files_count": MetadataValue.int(
                            safe_int(discovery_result["total_files"])
                        ),
                        "file_pattern": MetadataValue.text(config.file_path_pattern),
                        "execution_time_seconds": MetadataValue.float(safe_float(execution_time)),
                        "job_id": MetadataValue.text(job_id),
                        "transformer": MetadataValue.text(
                            transformer.get_transformation_name()
                        ),
                    }
                )
            finally:
                spark.stop()

        return discovery_asset

    def create_processing_asset(self, asset_name: str, discovery_asset_name: str):
        """Create file processing asset"""

        @asset(
            name=asset_name,
            group_name=self.group_name,
            description=f"Process {asset_name} files into DataFrame",
            compute_kind="spark",
            deps=[discovery_asset_name],
        )
        def processing_asset(
            context: AssetExecutionContext,
            config: PipelineAssetConfig,
        ) -> Output:
            logger = get_dagster_logger()

            # Get job_id from discovery asset metadata
            discovery_event = context.instance.get_latest_materialization_event(
                context.asset_key_for_input(discovery_asset_name)
            )
            job_id = discovery_event.dagster_event.event_specific_data.materialization.metadata[
                "job_id"
            ].value

            try:
                spark = create_spark_session(
                    spark_version=SparkVersion.SPARK_CONNECT_3_5,
                    app_name=f"{config.app_name_prefix}_{asset_name}_processing",
                    catalog="iceberg",
                )

                # Create pipeline config and instance
                pipeline_config = PipelineConfig(
                    namespace=config.namespace,
                    table_name=config.table_name,
                    file_path_pattern=config.file_path_pattern,
                    app_name=f"{config.app_name_prefix}_{asset_name}",
                    batch_id=time.strftime("%Y%m%d"),
                    temp_storage_path=config.temp_storage_path,
                    worker_memory_mb=config.worker_memory_mb,
                    memory_safety_factor=config.memory_safety_factor,
                    processing_overhead_factor=config.processing_overhead_factor,
                    extraction_rules=config.extraction_rules,
                    mode=config.mode,
                )

                transformer = self.transformer_class()
                pipeline = MemoryAwareELTPipeline(pipeline_config, transformer)

                # Execute full pipeline (since processing includes discovery, partitioning, etc.)
                job_metrics = pipeline.execute(spark)

                logger.info(f"✅ Pipeline completed: {job_metrics['job_status']}")

                return Output(
                    value=job_metrics,
                    metadata={
                        "records_processed": MetadataValue.int(
                            safe_int(job_metrics.get("processing_state", {}).get(
                                "total_records_processed", 0
                            ))
                        ),
                        "job_id": MetadataValue.text(job_id),
                        "processing_approach": MetadataValue.text(
                            job_metrics.get("processing_approach", "unknown")
                        ),
                        "successful_partitions": MetadataValue.int(
                            safe_int(job_metrics.get("processing_state", {}).get(
                                "successful_partitions", 0
                            ))
                        ),
                        "total_partitions": MetadataValue.int(
                            safe_int(job_metrics.get("processing_state", {}).get(
                                "total_partitions", 0
                            ))
                        ),
                    },
                )
            finally:
                spark.stop()

        return processing_asset

    def create_validation_asset(self, asset_name: str, processing_asset_name: str):
        """Create validation asset"""

        @asset(
            name=asset_name,
            group_name=self.group_name,
            description=f"Validate {asset_name} ingestion results",
            compute_kind="spark",
            deps=[processing_asset_name],
        )
        def validation_asset(
            context: AssetExecutionContext,
            config: PipelineAssetConfig,
        ) -> MaterializeResult:
            logger = get_dagster_logger()

            # Get the processing result from the upstream asset
            processing_event = context.instance.get_latest_materialization_event(
                context.asset_key_for_input(processing_asset_name)
            )

            if not processing_event:
                raise Exception(
                    f"No materialization found for upstream asset: {processing_asset_name}"
                )

            # Extract job metrics from upstream asset metadata
            upstream_metadata = (
                processing_event.dagster_event.event_specific_data.materialization.metadata
            )
            expected_records = safe_int(upstream_metadata.get(
                "records_processed", MetadataValue.int(0)
            ).value)
            
            processing_approach = upstream_metadata.get(
                "processing_approach", MetadataValue.text("unknown")
            ).value

            # Use the integrated WAP branch validation method
            try:
                spark = create_spark_session(
                    spark_version=SparkVersion.SPARK_CONNECT_3_5,
                    app_name=f"{config.app_name_prefix}_{asset_name}_validation",
                    catalog="iceberg",
                )
                
                # Create a pipeline instance to use the validation method
                pipeline_config = PipelineConfig(
                    namespace=config.namespace,
                    table_name=config.table_name,
                    file_path_pattern="dummy",  # Not used for validation
                    app_name=f"{config.app_name_prefix}_{asset_name}_validation",
                    batch_id=time.strftime("%Y%m%d"),
                )
                
                # Use a dummy transformer since we're only validating
                from src.utils.transformers import LegalMetadataTransformer
                dummy_transformer = LegalMetadataTransformer()
                pipeline = MemoryAwareELTPipeline(pipeline_config, dummy_transformer)
                
                # Perform WAP branch validation using the integrated method
                validation_passed = pipeline.validate_wap_branch(
                    spark=spark,
                    expected_count=expected_records,
                    batch_date=time.strftime("%Y%m%d")
                )
                
                # Get actual count for metadata (re-query for consistency)
                table_full_name = f"{config.namespace}.{config.table_name}"
                staging_branch_table = f"{table_full_name}.branch_staging_{time.strftime('%Y%m%d')}"
                
                try:
                    actual_count_df = spark.sql(f"SELECT COUNT(*) as record_count FROM {staging_branch_table}")
                    records_written = safe_int(actual_count_df.collect()[0]["record_count"])
                    table_exists = True
                    logger.info(f"📊 WAP branch validation result: {records_written} records, validation {'passed' if validation_passed else 'failed'}")
                except Exception as count_error:
                    # Try main table for count
                    try:
                        actual_count_df = spark.sql(f"SELECT COUNT(*) as record_count FROM {table_full_name}")
                        records_written = safe_int(actual_count_df.collect()[0]["record_count"])
                        table_exists = True
                        logger.info(f"📊 Main table fallback: {records_written} records, validation {'passed' if validation_passed else 'failed'}")
                    except:
                        records_written = 0
                        table_exists = False
                        validation_passed = False
                
            except Exception as spark_error:
                logger.error(f"❌ Could not create Spark session for validation: {spark_error}")
                records_written = 0
                table_exists = False
                validation_passed = False
            finally:
                try:
                    spark.stop()
                except:
                    pass

            # validation_passed is already set by the pipeline.validate_wap_branch method

            # Detailed logging
            if not table_exists:
                logger.error(f"❌ Validation failed: Table {config.namespace}.{config.table_name} is not accessible")
            elif records_written == 0:
                logger.error(f"❌ Validation failed: No records found in table")
            elif records_written != expected_records:
                logger.error(f"❌ Validation failed: Record count mismatch")
                logger.error(f"   Expected: {expected_records}, Found: {records_written}")
            else:
                logger.info(f"✅ Validation passed: {records_written} records match expected count")

            logger.info(
                f"📊 Validation summary - Expected: {expected_records}, Actual: {records_written}, Status: {'PASSED' if validation_passed else 'FAILED'}"
            )

            return MaterializeResult(
                metadata={
                    "validation_status": MetadataValue.text(
                        "passed" if validation_passed else "failed"
                    ),
                    "expected_records": MetadataValue.int(safe_int(expected_records)),
                    "actual_records": MetadataValue.int(safe_int(records_written)),
                    "processing_approach": MetadataValue.text(processing_approach),
                    "table_exists": MetadataValue.bool(table_exists),
                    "table_name": MetadataValue.text(f"{config.namespace}.{config.table_name}"),
                    "record_count_match": MetadataValue.bool(records_written == expected_records),
                }
            )

        return validation_asset

    def create_summary_asset(self, asset_name: str, *validation_asset_names):
        """Create pipeline summary asset"""

        @asset(
            name=asset_name,
            group_name=self.group_name,
            description=f"Pipeline summary for {self.group_name}",
            compute_kind="summary",
            deps=list(validation_asset_names),
        )
        def summary_asset(
            context: AssetExecutionContext,
            config: PipelineAssetConfig,
        ) -> MaterializeResult:
            logger = get_dagster_logger()
            start_time = time.time()

            # Collect validation results from all dependent assets
            total_records = 0
            all_passed = True
            validation_results = {}

            for validation_asset_name in validation_asset_names:
                try:
                    validation_event = context.instance.get_latest_materialization_event(
                        context.asset_key_for_input(validation_asset_name)
                    )

                    if validation_event:
                        metadata = (
                            validation_event.dagster_event.event_specific_data.materialization.metadata
                        )
                        validation_status = metadata.get(
                            "validation_status", MetadataValue.text("failed")
                        ).value
                        
                        # Safely get actual_records with better error handling
                        try:
                            actual_records_metadata = metadata.get("actual_records", MetadataValue.int(0))
                            actual_records = safe_int(actual_records_metadata.value)
                        except (AttributeError, TypeError, ValueError) as e:
                            logger.warning(f"Could not parse actual_records for {validation_asset_name}: {e}")
                            actual_records = 0

                        validation_results[validation_asset_name] = {
                            "status": validation_status,
                            "records": actual_records,
                        }

                        total_records += actual_records
                        if validation_status != "passed":
                            all_passed = False
                    else:
                        logger.warning(f"No materialization event found for {validation_asset_name}")
                        all_passed = False
                        validation_results[validation_asset_name] = {
                            "status": "failed",
                            "records": 0,
                        }
                except Exception as e:
                    logger.error(f"Error processing validation asset {validation_asset_name}: {e}")
                    all_passed = False
                    validation_results[validation_asset_name] = {
                        "status": "error",
                        "records": 0,
                        "error": str(e)
                    }

            pipeline_status = "passed" if all_passed else "failed"
            execution_time = time.time() - start_time

            # Log summary
            logger.info(f"📊 {self.group_name.title()} Pipeline Summary:")
            for asset_name, result in validation_results.items():
                status_emoji = "✅" if result["status"] == "passed" else "❌"
                logger.info(
                    f"   {asset_name}: {status_emoji} ({result['records']} records)"
                )
            logger.info(
                f"   Overall status: {'✅ PASSED' if all_passed else '❌ FAILED'}"
            )
            logger.info(f"   Total records: {total_records:,}")

            # Fail pipeline if there are issues
            if not all_passed:
                failed_assets = [
                    name
                    for name, result in validation_results.items()
                    if result["status"] != "passed"
                ]
                error_msg = f"{self.group_name} pipeline failed: {', '.join(failed_assets)} validation(s) failed"
                logger.error(f"❌ {error_msg}")
                raise Exception(error_msg)

            return MaterializeResult(
                metadata={
                    "pipeline_status": MetadataValue.text(pipeline_status),
                    "total_records": MetadataValue.int(safe_int(total_records)),
                    "assets_validated": MetadataValue.int(safe_int(len(validation_asset_names))),
                    "execution_time_seconds": MetadataValue.float(safe_float(execution_time)),
                    "validation_results": MetadataValue.json(validation_results),
                }
            )

        return summary_asset

    def create_asset_set(self, base_name: str):
        """Create a complete set of assets for a pipeline"""
        discovery_name = f"{base_name}_files"
        processing_name = f"{base_name}_processed"
        validation_name = f"{base_name}_validation"
        summary_name = f"{base_name}_summary"

        return {
            "discovery": self.create_discovery_asset(discovery_name),
            "processing": self.create_processing_asset(processing_name, discovery_name),
            "validation": self.create_validation_asset(
                validation_name, processing_name
            ),
            "summary": self.create_summary_asset(summary_name, validation_name),
        }


def create_pipeline_assets(
    transformer_class: Type[DataTransformer], group_name: str, asset_names: list
) -> list:
    """
    Factory function to create a complete set of pipeline assets

    Args:
        transformer_class: DataTransformer implementation
        group_name: Dagster group name
        asset_names: List of base names for asset sets

    Returns:
        List of all created assets
    """
    factory = GenericPipelineAssets(transformer_class, group_name)
    all_assets = []

    for base_name in asset_names:
        asset_set = factory.create_asset_set(base_name)
        all_assets.extend(asset_set.values())

    return all_assets
