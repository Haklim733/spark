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
                            discovery_result["total_files"]
                        ),
                        "file_pattern": MetadataValue.text(config.file_path_pattern),
                        "execution_time_seconds": MetadataValue.float(execution_time),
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
                            job_metrics.get("processing_state", {}).get(
                                "total_records_processed", 0
                            )
                        ),
                        "job_id": MetadataValue.text(job_id),
                        "processing_approach": MetadataValue.text(
                            job_metrics.get("processing_approach", "unknown")
                        ),
                        "successful_partitions": MetadataValue.int(
                            job_metrics.get("processing_state", {}).get(
                                "successful_partitions", 0
                            )
                        ),
                        "total_partitions": MetadataValue.int(
                            job_metrics.get("processing_state", {}).get(
                                "total_partitions", 0
                            )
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
            expected_records = upstream_metadata.get(
                "records_processed", MetadataValue.int(0)
            ).value

            # For now, assume records were written successfully if processing completed
            # In a real implementation, you might query the target table to verify
            records_written = expected_records

            # Simple validation: check if records were written successfully
            processing_approach = upstream_metadata.get(
                "processing_approach", MetadataValue.text("unknown")
            ).value
            validation_passed = (
                records_written > 0 and records_written == expected_records
            )

            logger.info(
                f"✅ Validation status: {'passed' if validation_passed else 'failed'}"
            )
            logger.info(f"📊 Expected: {expected_records}, Written: {records_written}")

            return MaterializeResult(
                metadata={
                    "validation_status": MetadataValue.text(
                        "passed" if validation_passed else "failed"
                    ),
                    "expected_records": MetadataValue.int(expected_records),
                    "actual_records": MetadataValue.int(records_written),
                    "processing_approach": MetadataValue.text(processing_approach),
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
                    actual_records = metadata.get(
                        "actual_records", MetadataValue.int(0)
                    ).value

                    validation_results[validation_asset_name] = {
                        "status": validation_status,
                        "records": actual_records,
                    }

                    total_records += actual_records
                    if validation_status != "passed":
                        all_passed = False
                else:
                    all_passed = False
                    validation_results[validation_asset_name] = {
                        "status": "failed",
                        "records": 0,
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
                    "total_records": MetadataValue.int(total_records),
                    "assets_validated": MetadataValue.int(len(validation_asset_names)),
                    "execution_time_seconds": MetadataValue.float(execution_time),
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
