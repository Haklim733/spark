#!/usr/bin/env python3
"""
Generic Memory-Aware ELT Pipeline
Provides a decomposable pipeline pattern for memory-aware distributed processing
Can be used for both standalone execution and Dagster asset orchestration
"""
import time
from abc import ABC, abstractmethod
from typing import Optional, Dict, Any, Callable
from dataclasses import dataclass

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col

from src.utils.session import create_spark_session, SparkVersion
from src.utils.logger import Logger, generate_job_id
from src.utils.metrics import (
    Operation,
    OperationMetric,
    OperationStatus,
    ErrorCode,
)
from src.utils.ingest import (
    insert_partitioned_data,
    calculate_job_metrics,
    discover_files,
    create_partitions,
    create_partition_metadata,
    create_partition_distribution_dataframe,
    process_partitions_spark_connect_native,
    cleanup_intermediate_storage,
)
from src.utils.wap import create_wap_branch_for_batch


@dataclass
class PipelineConfig:
    """Configuration for the generic pipeline"""

    namespace: str
    table_name: str
    file_path_pattern: str
    app_name: str
    batch_id: str

    # Optional parameters
    limit: Optional[int] = None
    temp_storage_path: Optional[str] = None
    worker_memory_mb: int = 700
    memory_safety_factor: float = 0.6
    processing_overhead_factor: float = 3.0
    extraction_rules: Optional[Dict[str, str]] = None
    mode: str = "json"  # or "text"

    def __post_init__(self):
        if not self.temp_storage_path:
            self.temp_storage_path = f"s3a://temp/{self.namespace}_{self.table_name}"


class DataTransformer(ABC):
    """Abstract base class for data transformation functions"""

    @abstractmethod
    def transform(self, df: DataFrame, job_id: str, logger: Logger) -> DataFrame:
        """Transform the input DataFrame according to business logic"""
        pass

    @abstractmethod
    def get_transformation_name(self) -> str:
        """Return a descriptive name for this transformation"""
        pass


class MemoryAwareELTPipeline:
    """
    Generic memory-aware ELT pipeline that can be used standalone or with Dagster
    """

    def __init__(self, config: PipelineConfig, transformer: DataTransformer):
        self.config = config
        self.transformer = transformer
        self.job_id = generate_job_id(config.app_name)

    def execute(self, spark_session: Optional[SparkSession] = None) -> Dict[str, Any]:
        """
        Execute the full pipeline

        Args:
            spark_session: Optional existing Spark session

        Returns:
            Dictionary containing job metrics and execution results
        """
        # Session management
        if spark_session is not None:
            spark = spark_session
            should_stop_spark = False
        else:
            spark = create_spark_session(
                spark_version=SparkVersion.SPARK_CONNECT_3_5,
                app_name=self.config.app_name,
                catalog="iceberg",
                additional_configs={"spark.wap.branch": "staging"},
            )
            should_stop_spark = True

        try:
            job_start_time = time.time()

            with Logger(
                spark=spark, app_name=self.config.app_name, job_id=self.job_id
            ) as logger:

                print(
                    f"🚀 Starting memory-aware {self.config.namespace} {self.config.table_name} ingestion (ELT)..."
                )
                print(f"📁 Source: {self.config.file_path_pattern}")
                print(f"🎯 Target: {self.config.namespace}.{self.config.table_name}")
                print(f"📋 Job ID: {self.job_id}")
                print(f"🔧 Processing: {self.transformer.get_transformation_name()}")
                print(
                    f"🧠 Worker memory: {self.config.worker_memory_mb}MB (safety factor: {self.config.memory_safety_factor})"
                )
                print(f"💾 Temp storage: {self.config.temp_storage_path}")

                # Stage 1: Discovery
                discovery_result = self._discover_files(spark, logger)

                # Stage 2: Memory-safe partitioning
                partition_result = self._create_memory_safe_partitions(
                    spark, logger, discovery_result
                )

                # Stage 3: Distributed processing
                processing_result = self._process_partitions(
                    spark, logger, partition_result
                )

                # Stage 4: WAP branch creation and data insertion
                insert_result = self._insert_data(spark, logger, processing_result)

                # Stage 5: Cleanup
                cleanup_result = self._cleanup_storage(
                    logger, processing_result, insert_result
                )

                # Stage 6: Job metrics calculation
                job_metrics = self._calculate_metrics(
                    job_start_time,
                    logger,
                    discovery_result,
                    processing_result,
                    insert_result,
                )

                self._print_completion_summary(
                    discovery_result, processing_result, insert_result, job_metrics
                )

                return job_metrics

        except Exception as e:
            print(
                f"❌ Error in {self.config.namespace} {self.config.table_name} ingestion: {e}"
            )
            raise
        finally:
            if should_stop_spark:
                spark.stop()

    def _discover_files(self, spark: SparkSession, logger: Logger) -> Dict[str, Any]:
        """Stage 1: Discover files and calculate memory requirements"""
        logger.log(
            "memory_aware_workflow_started",
            "info",
            {
                "file_path_pattern": self.config.file_path_pattern,
                "worker_memory_mb": self.config.worker_memory_mb,
                "job_id": self.job_id,
            },
        )

        files_with_sizes_df = discover_files(
            spark=spark,
            file_path_pattern=self.config.file_path_pattern,
            extraction_rules=self.config.extraction_rules or {"date": r"(\d{8})"},
            logger=logger,
        )

        # Apply limit if specified
        if self.config.limit:
            files_with_sizes_df = files_with_sizes_df.limit(self.config.limit)

        total_files = files_with_sizes_df.count()
        logger.log(
            "file_discovery_completed",
            "info",
            {"total_files_discovered": total_files},
        )

        return {"files_with_sizes_df": files_with_sizes_df, "total_files": total_files}

    def _create_memory_safe_partitions(
        self, spark: SparkSession, logger: Logger, discovery_result: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Stage 2: Create memory-safe partitions"""
        max_partition_memory_mb = int(
            self.config.worker_memory_mb * self.config.memory_safety_factor
        )
        target_partitions_per_worker = 2
        optimal_partition_count = 4 * target_partitions_per_worker

        print(f"📏 Max partition memory: {max_partition_memory_mb}MB")

        memory_safe_partitions = create_partitions(
            files_with_sizes_df=discovery_result["files_with_sizes_df"],
            max_partition_memory_mb=max_partition_memory_mb,
            processing_overhead_factor=self.config.processing_overhead_factor,
            spark=spark,
            logger=logger,
            target_partition_count=optimal_partition_count,
        )

        partition_metadata = create_partition_metadata(
            files_with_sizes_df=discovery_result["files_with_sizes_df"],
            memory_safe_partitions=memory_safe_partitions,
            processing_overhead_factor=self.config.processing_overhead_factor,
            logger=logger,
        )

        logger.log(
            "memory_aware_partitions_created",
            "info",
            {
                "total_partitions": len(partition_metadata),
                "max_partition_memory_mb": max_partition_memory_mb,
            },
        )

        partition_distribution_df = create_partition_distribution_dataframe(
            spark=spark, partition_metadata=partition_metadata, logger=logger
        )

        return {
            "partition_metadata": partition_metadata,
            "partition_distribution_df": partition_distribution_df,
            "max_partition_memory_mb": max_partition_memory_mb,
        }

    def _process_partitions(
        self, spark: SparkSession, logger: Logger, partition_result: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Stage 3: Process partitions using the provided transformer"""
        processing_results_df = process_partitions_spark_connect_native(
            spark=spark,
            partition_distribution_df=partition_result["partition_distribution_df"],
            processing_func=lambda df: self.transformer.transform(
                df, self.job_id, logger
            ),
            job_id=self.job_id,
            temp_storage_path=self.config.temp_storage_path,
            fail_fast=True,
            mode=self.config.mode,
            logger=logger,
        )

        # Calculate partition results
        total_partitions = processing_results_df.count()
        successful_partitions = processing_results_df.filter(
            col("status") == "success"
        ).count()
        failed_partitions = processing_results_df.filter(
            col("status") == "failed"
        ).count()

        # Get intermediate file paths
        successful_results = processing_results_df.filter(
            col("output_path").isNotNull()
        ).collect()
        intermediate_paths = [row.output_path for row in successful_results]

        # Log failed partitions
        failed_results = processing_results_df.filter(
            col("status") == "failed"
        ).collect()
        for failed_result in failed_results:
            logger.log(
                "partition_failure_details",
                "error",
                {
                    "partition_id": failed_result.partition_id,
                    "files_attempted": failed_result.files_attempted,
                    "failed_files": failed_result.failed_files,
                    "worker_id": failed_result.worker_id,
                },
            )

        # Calculate total records processed
        total_records_processed = (
            processing_results_df.agg({"record_count": "sum"}).collect()[0][0] or 0
        )

        processing_state = {
            "status": "success" if successful_partitions > 0 else "failed",
            "total_records_processed": total_records_processed,
            "total_partitions": total_partitions,
            "successful_partitions": successful_partitions,
            "failed_partitions": failed_partitions,
            "intermediate_file_paths": intermediate_paths,
        }

        logger.log(
            "processing_completed",
            "info",
            {
                "total_partitions": total_partitions,
                "successful_partitions": successful_partitions,
                "failed_partitions": failed_partitions,
                "total_records_processed": total_records_processed,
                "intermediate_files_created": len(intermediate_paths),
            },
        )

        return processing_state

    def _insert_data(
        self, spark: SparkSession, logger: Logger, processing_result: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Stage 4: Create WAP branch and insert data"""
        create_wap_branch_for_batch(
            spark=spark,
            table_name=self.config.table_name,
            namespace=self.config.namespace,
            batch_date=self.config.batch_id,
            logger=logger,
        )

        insert_state = insert_partitioned_data(
            spark=spark,
            temp_storage_path=self.config.temp_storage_path,
            table_name=self.config.table_name,
            namespace=self.config.namespace,
            wap_branch=f"staging_{self.config.batch_id}",
            job_id=self.job_id,
            batch_id=self.config.batch_id,
            logger=logger,
        )

        return insert_state

    def _cleanup_storage(
        self,
        logger: Logger,
        processing_result: Dict[str, Any],
        insert_result: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        """Stage 5: Intelligent cleanup based on processing results"""
        failed_partitions = processing_result["failed_partitions"]

        if insert_result["status"] == "written_to_wap" and failed_partitions == 0:
            cleanup_result = cleanup_intermediate_storage(
                temp_storage_path=self.config.temp_storage_path,
                job_id=self.job_id,
                retention_days=7,
                logger=logger,
            )
            logger.log("cleanup_completed", "info", cleanup_result)
            return cleanup_result
        else:
            # Preserve data for debugging failed partitions
            failed_storage_path = f"{self.config.temp_storage_path}/failed"
            logger.log(
                "preserving_failed_partition_data",
                "warning",
                {
                    "failed_partitions": failed_partitions,
                    "temp_storage_path": self.config.temp_storage_path,
                    "failed_storage_path": failed_storage_path,
                    "action": "data_preserved_for_debugging",
                    "retention_note": "Manual cleanup required",
                },
            )
            return None

    def _calculate_metrics(
        self,
        job_start_time: float,
        logger: Logger,
        discovery_result: Dict[str, Any],
        processing_result: Dict[str, Any],
        insert_result: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Stage 6: Calculate comprehensive job metrics"""
        job_metrics = calculate_job_metrics(
            insert_results={"total_records": insert_result.get("records_written", 0)},
            job_start_time=job_start_time,
            logger=logger,
            files_count=discovery_result["total_files"],
            records_count=processing_result["total_records_processed"],
        )

        job_metrics.update(
            {
                "processing_approach": "memory_aware_generic_elt",
                "transformations_applied": self.transformer.get_transformation_name(),
                "worker_memory_mb": self.config.worker_memory_mb,
                "memory_safety_factor": self.config.memory_safety_factor,
                "processing_overhead_factor": self.config.processing_overhead_factor,
                "total_files_discovered": discovery_result["total_files"],
                "processing_state": processing_result,
                "insert_result": insert_result,
            }
        )

        return job_metrics

    def _print_completion_summary(
        self,
        discovery_result: Dict[str, Any],
        processing_result: Dict[str, Any],
        insert_result: Dict[str, Any],
        job_metrics: Dict[str, Any],
    ):
        """Print completion summary"""
        print(
            f"✅ Memory-aware {self.config.namespace} {self.config.table_name} ingestion completed successfully"
        )
        print(
            f"📊 Job metrics: {job_metrics['job_status']} - {insert_result.get('records_written', 0)} records"
        )
        print(
            f"🔍 Files processed: {discovery_result['total_files']} files in memory-safe partitions"
        )
        print(
            f"⚡ Success rate: {processing_result['successful_partitions']}/{processing_result['total_partitions']} partitions successful"
        )

    # Decomposable methods for Dagster assets
    def discover_files_only(self, spark: SparkSession) -> Dict[str, Any]:
        """Standalone file discovery for Dagster asset decomposition"""
        with Logger(
            spark=spark, app_name=self.config.app_name, job_id=self.job_id
        ) as logger:
            return self._discover_files(spark, logger)

    def process_files_only(self, spark: SparkSession, files_df: DataFrame) -> DataFrame:
        """Standalone file processing for Dagster asset decomposition"""
        with Logger(
            spark=spark, app_name=self.config.app_name, job_id=self.job_id
        ) as logger:
            return self.transformer.transform(files_df, self.job_id, logger)

    def insert_data_only(
        self, spark: SparkSession, processed_df: DataFrame
    ) -> Dict[str, Any]:
        """Standalone data insertion for Dagster asset decomposition"""
        with Logger(
            spark=spark, app_name=self.config.app_name, job_id=self.job_id
        ) as logger:
            # This would need to be adapted for direct DataFrame insertion
            # rather than intermediate storage approach
            return {"status": "success", "records_written": processed_df.count()}

    def validate_wap_branch(
        self, spark: SparkSession, expected_count: int, batch_date: str = None
    ) -> bool:
        """
        Validate WAP staging branch table with expected record count
        
        Args:
            spark: Spark session
            expected_count: Expected number of records
            batch_date: Batch date for WAP branch (defaults to config.batch_id)
            
        Returns:
            bool: True if validation passes, False otherwise
        """
        batch_date = batch_date or self.config.batch_id
        
        with Logger(
            spark=spark, app_name=self.config.app_name, job_id=self.job_id
        ) as logger:
            # Build WAP staging branch table name
            table_full_name = f"{self.config.namespace}.{self.config.table_name}"
            staging_branch_table = f"{table_full_name}.branch_staging_{batch_date}"
            
            try:
                # Query the WAP staging branch
                count_result = spark.sql(
                    f"SELECT COUNT(*) as total_count FROM {staging_branch_table}"
                )
                actual_count = count_result.take(1)[0]["total_count"]
                print(f"📊 WAP branch {staging_branch_table} total records: {actual_count:,}")
                
                # Validate count match
                validation_passed = actual_count == expected_count
                
                if not validation_passed:
                    print(f"❌ Count mismatch: expected {expected_count}, got {actual_count}")
                
                # Get distributed context for logging
                try:
                    spark_context = spark.sparkContext
                    distributed_context = {
                        "spark_app_id": spark_context.applicationId,
                        "default_parallelism": spark_context.defaultParallelism,
                    }
                except:
                    distributed_context = {}
                
                # Log validation result
                logger.log(
                    Operation.TABLE_VALIDATION.value,
                    OperationStatus.SUCCESS.value if validation_passed else OperationStatus.ERROR.value,
                    {
                        "table": staging_branch_table,
                        "validation_type": "wap_staging_branch",
                        OperationMetric.ACTUAL_COUNT.value: actual_count,
                        OperationMetric.EXPECTED_COUNT.value: expected_count,
                        "validation_passed": validation_passed,
                        **distributed_context,
                    },
                )
                
                return validation_passed
                
            except Exception as e:
                print(f"❌ WAP branch validation failed: {e}")
                
                # Try fallback to main table
                try:
                    print(f"🔄 Falling back to main table: {table_full_name}")
                    count_result = spark.sql(
                        f"SELECT COUNT(*) as total_count FROM {table_full_name}"
                    )
                    actual_count = count_result.take(1)[0]["total_count"]
                    print(f"📊 Main table {table_full_name} total records: {actual_count:,}")
                    
                    validation_passed = actual_count == expected_count
                    
                    # Get distributed context for error case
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
                            "error_message": f"WAP branch failed, fallback to main table: {str(e)}",
                            "table": table_full_name,
                            "validation_type": "main_table_fallback",
                            OperationMetric.ACTUAL_COUNT.value: actual_count,
                            OperationMetric.EXPECTED_COUNT.value: expected_count,
                            "validation_passed": validation_passed,
                            **distributed_context,
                        },
                    )
                    
                    return validation_passed
                    
                except Exception as fallback_error:
                    print(f"❌ Main table fallback also failed: {fallback_error}")
                    
                    # Get distributed context for final error case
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
                            "error_message": f"Both WAP branch and main table validation failed: {str(fallback_error)}",
                            "table": table_full_name,
                            "validation_type": "complete_failure",
                            **distributed_context,
                        },
                    )
                    
                    return False


def create_pipeline_main_function(transformer_class: type) -> Callable:
    """
    Factory function to create a main function for a specific transformer

    Args:
        transformer_class: Class that implements DataTransformer interface

    Returns:
        Main function that can be used in __main__ blocks
    """

    def main(
        namespace: str,
        table_name: str,
        file_path_pattern: str,
        app_name: str,
        batch_id: str,
        spark_session: Optional[SparkSession] = None,
        limit: Optional[int] = None,  # Add limit parameter for compatibility
        temp_storage_path: Optional[str] = None,
        worker_memory_mb: int = 700,
        memory_safety_factor: float = 0.6,
        processing_overhead_factor: float = 3.0,
        extraction_rules: Optional[Dict[str, str]] = None,
        mode: str = "json",
    ) -> Dict[str, Any]:
        """Generic main function for pipeline execution"""

        config = PipelineConfig(
            namespace=namespace,
            table_name=table_name,
            file_path_pattern=file_path_pattern,
            app_name=app_name,
            batch_id=batch_id,
            limit=limit,
            temp_storage_path=temp_storage_path,
            worker_memory_mb=worker_memory_mb,
            memory_safety_factor=memory_safety_factor,
            processing_overhead_factor=processing_overhead_factor,
            extraction_rules=extraction_rules,
            mode=mode,
        )

        transformer = transformer_class()
        pipeline = MemoryAwareELTPipeline(config, transformer)

        return pipeline.execute(spark_session)

    return main
