#!/usr/bin/env python3
"""
Data Transformers for Generic Pipeline
Implements specific transformation logic for different data types
"""
import time
from typing import Dict, Any

from pyspark.sql import DataFrame
from pyspark.sql.types import StringType, DoubleType, IntegerType, TimestampType
from pyspark.sql.functions import (
    col,
    lit,
    current_timestamp,
    input_file_name,
    regexp_extract,
    decode,
    spark_partition_id,
    monotonically_increasing_id,
)

from src.utils.pipeline import DataTransformer
from src.utils.logger import Logger
from src.utils.metrics import Operation, OperationStatus


class LegalMetadataTransformer(DataTransformer):
    """Transformer for legal document metadata (JSON files)"""

    def transform(self, df: DataFrame, job_id: str, logger: Logger) -> DataFrame:
        """Transform legal metadata files without JSON parsing (pure ELT)"""
        processing_start = time.time()

        # Debug logging using custom logger
        logger.log("DEBUG", "SUCCESS", {
            "message": f"DataFrame schema: {df.schema}",
            "columns": df.columns,
            "row_count": df.count()
        })

        raw_df = df.select(
            # Generate document_id from file path (extract filename without extension)
            regexp_extract(col("path"), r".*/([^/]+)\.json$", 1)
            .alias("document_id")
            .cast(StringType()),
            
            # Extract document_type from path (e.g., contract, agreement)
            regexp_extract(col("path"), r".*/(\w+)/metadata/.*", 1)
            .alias("document_type")
            .cast(StringType()),
            
            # Raw content
            decode(col("content"), "UTF-8").alias("content"),
            
            # File tracking
            col("path").alias("file_path").cast(StringType()),
            regexp_extract(col("path"), r".*/(\d{8})/.*", 1)
            .alias("file_date")
            .cast(StringType()),
            
            # Processing metadata
            current_timestamp().alias("generated_at"),
            
            # Audit fields
            lit(job_id).cast(StringType()).alias("job_id"),
            spark_partition_id().cast(StringType()).alias("partition_id"),
            current_timestamp().alias("loaded_at"),
            current_timestamp().alias("updated_at"),
        )

        print("🔍 DEBUG: Processed DataFrame with decoded content:")
        raw_df.show(2, truncate=False)

        record_count = int(raw_df.count())
        processing_time = time.time() - processing_start

        logger.log(
            Operation.DATAFRAME_OPERATION.value,
            OperationStatus.SUCCESS.value,
            {
                "operation": "legal_metadata_transform_complete",
                "processing_time_ms": int(processing_time * 1000),
                "records_loaded": record_count,
                "transformation_applied": "raw_elt_decode_utf8",
            },
        )

        return raw_df

    def get_transformation_name(self) -> str:
        return "legal_metadata_raw_elt"


class LegalContentTransformer(DataTransformer):
    """Transformer for legal document content (text files)"""

    def transform(self, df: DataFrame, job_id: str, logger: Logger) -> DataFrame:
        """Transform legal content files without extraction (pure ELT)"""
        processing_start = time.time()

        raw_df = df.select(
            # Generate document_id from file path (extract filename without extension)
            regexp_extract(col("path"), r".*/([^/]+)\.txt$", 1)
            .alias("document_id")
            .cast(StringType()),
            
            # Extract document_type from path (e.g., contract, agreement)
            regexp_extract(col("path"), r".*/(\w+)/content/.*", 1)
            .alias("document_type")
            .cast(StringType()),
            
            # Content data
            col("content").cast(StringType()),
            current_timestamp().alias("generated_at"),
            
            # File tracking
            col("path").cast(StringType()).alias("file_path"),
            regexp_extract(col("path"), r".*/(\d{8})/.*", 1)
            .alias("file_date")
            .cast(StringType()),
            
            # Audit fields
            lit(job_id).cast(StringType()).alias("job_id"),
            spark_partition_id().cast(StringType()).alias("partition_id"),
            current_timestamp().alias("loaded_at"),
            current_timestamp().alias("updated_at"),
        )

        record_count = int(raw_df.count())
        processing_time = time.time() - processing_start

        logger.log(
            Operation.DATAFRAME_OPERATION.value,
            OperationStatus.SUCCESS.value,
            {
                "operation": "legal_content_transform_complete",
                "processing_time_ms": int(processing_time * 1000),
                "records_loaded": record_count,
                "transformation_applied": "raw_elt_text",
            },
        )

        return raw_df

    def get_transformation_name(self) -> str:
        return "legal_content_raw_elt"


class EnergySiteTransformer(DataTransformer):
    """Transformer for energy site data (parquet files)"""

    def transform(self, df: DataFrame, job_id: str, logger: Logger) -> DataFrame:
        """Transform energy site data with type casting"""
        processing_start = time.time()

        # Add distributed processing columns if needed
        processed_df = df

        # Safe cast numeric columns
        numeric_columns = [
            "av_pressure",
            "av_temp",
            "elevation",
            "latitude",
            "longitude",
        ]
        for col_name in numeric_columns:
            if col_name in df.columns:
                processed_df = processed_df.withColumn(
                    col_name, col(col_name).cast(DoubleType())
                )

        # Add required audit columns
        processed_df = processed_df.withColumn("job_id", lit(job_id))
        processed_df = processed_df.withColumn("loaded_at", current_timestamp())
        processed_df = processed_df.withColumn("updated_at", current_timestamp())

        record_count = int(processed_df.count())
        processing_time = time.time() - processing_start

        logger.log(
            Operation.DATAFRAME_OPERATION.value,
            OperationStatus.SUCCESS.value,
            {
                "operation": "energy_site_transform_complete",
                "processing_time_ms": int(processing_time * 1000),
                "records_processed": record_count,
                "transformation_applied": "type_casting_and_audit_columns",
                "numeric_columns_cast": numeric_columns,
            },
        )

        return processed_df

    def get_transformation_name(self) -> str:
        return "energy_site_type_casting"


class EnergySystemTransformer(DataTransformer):
    """Transformer for energy system data (parquet files)"""

    def transform(self, df: DataFrame, job_id: str, logger: Logger) -> DataFrame:
        """Transform energy system data with type casting"""
        processing_start = time.time()

        processed_df = df

        # Safe cast numeric columns
        numeric_columns = ["area", "power"]
        for col_name in numeric_columns:
            if col_name in df.columns:
                processed_df = processed_df.withColumn(
                    col_name, col(col_name).cast(DoubleType())
                )

        # Safe cast timestamp columns
        timestamp_columns = ["ended_on", "started_on"]
        for col_name in timestamp_columns:
            if col_name in df.columns:
                processed_df = processed_df.withColumn(
                    col_name, col(col_name).cast(TimestampType())
                )

        # Add required audit columns
        processed_df = processed_df.withColumn("job_id", lit(job_id))
        processed_df = processed_df.withColumn("loaded_at", current_timestamp())
        processed_df = processed_df.withColumn("updated_at", current_timestamp())

        record_count = int(processed_df.count())
        processing_time = time.time() - processing_start

        logger.log(
            Operation.DATAFRAME_OPERATION.value,
            OperationStatus.SUCCESS.value,
            {
                "operation": "energy_system_transform_complete",
                "processing_time_ms": int(processing_time * 1000),
                "records_processed": record_count,
                "transformation_applied": "type_casting_and_audit_columns",
                "numeric_columns_cast": numeric_columns,
                "timestamp_columns_cast": timestamp_columns,
            },
        )

        return processed_df

    def get_transformation_name(self) -> str:
        return "energy_system_type_casting"


class EnergyPVDataTransformer(DataTransformer):
    """Transformer for energy PV data (parquet files)"""

    def transform(self, df: DataFrame, job_id: str, logger: Logger) -> DataFrame:
        """Transform energy PV data with comprehensive type casting"""
        processing_start = time.time()

        processed_df = df

        # Safe cast integer columns
        integer_columns = ["system_id", "year", "month", "day"]
        for col_name in integer_columns:
            if col_name in df.columns:
                processed_df = processed_df.withColumn(
                    col_name, col(col_name).cast(IntegerType())
                )

        # Safe cast numeric columns
        numeric_columns = ["value"]
        for col_name in numeric_columns:
            if col_name in df.columns:
                processed_df = processed_df.withColumn(
                    col_name, col(col_name).cast(DoubleType())
                )

        # Safe cast timestamp columns
        timestamp_columns = ["measured_on", "utc_measured_on"]
        for col_name in timestamp_columns:
            if col_name in df.columns:
                processed_df = processed_df.withColumn(
                    col_name, col(col_name).cast(TimestampType())
                )

        # Add required audit columns
        processed_df = processed_df.withColumn("job_id", lit(job_id))
        processed_df = processed_df.withColumn("loaded_at", current_timestamp())
        processed_df = processed_df.withColumn("updated_at", current_timestamp())

        record_count = int(processed_df.count())
        processing_time = time.time() - processing_start

        logger.log(
            Operation.DATAFRAME_OPERATION.value,
            OperationStatus.SUCCESS.value,
            {
                "operation": "energy_pvdata_transform_complete",
                "processing_time_ms": int(processing_time * 1000),
                "records_processed": record_count,
                "transformation_applied": "comprehensive_type_casting_and_audit_columns",
                "integer_columns_cast": integer_columns,
                "numeric_columns_cast": numeric_columns,
                "timestamp_columns_cast": timestamp_columns,
            },
        )

        return processed_df

    def get_transformation_name(self) -> str:
        return "energy_pvdata_comprehensive_casting"


class GenericELTTransformer(DataTransformer):
    """Generic transformer for simple ELT scenarios"""

    def __init__(
        self,
        transformation_name: str = "generic_elt",
        type_casting_rules: Dict[str, Any] = None,
        add_audit_columns: bool = True,
    ):
        self.transformation_name = transformation_name
        self.type_casting_rules = type_casting_rules or {}
        self.add_audit_columns = add_audit_columns

    def transform(self, df: DataFrame, job_id: str, logger: Logger) -> DataFrame:
        """Generic transformation with configurable type casting"""
        processing_start = time.time()

        processed_df = df

        # Apply type casting rules
        for col_name, col_type in self.type_casting_rules.items():
            if col_name in df.columns:
                processed_df = processed_df.withColumn(
                    col_name, col(col_name).cast(col_type)
                )

        # Add audit columns if requested
        if self.add_audit_columns:
            processed_df = processed_df.withColumn("job_id", lit(job_id))
            processed_df = processed_df.withColumn("loaded_at", current_timestamp())
            processed_df = processed_df.withColumn("updated_at", current_timestamp())

        record_count = int(processed_df.count())
        processing_time = time.time() - processing_start

        logger.log(
            Operation.DATAFRAME_OPERATION.value,
            OperationStatus.SUCCESS.value,
            {
                "operation": f"{self.transformation_name}_complete",
                "processing_time_ms": int(processing_time * 1000),
                "records_processed": record_count,
                "transformation_applied": self.transformation_name,
                "type_casting_rules": str(self.type_casting_rules),
                "audit_columns_added": self.add_audit_columns,
            },
        )

        return processed_df

    def get_transformation_name(self) -> str:
        return self.transformation_name
