#!/usr/bin/env python3
"""
Legal Documents Metadata Raw Ingestion Pipeline (ELT Approach)
Loads raw legal document metadata files from S3 into legal.docs_metadata table
No transformations - pure data loading with memory-aware distributed processing
Uses generic pipeline pattern for decomposable execution
"""
import time
from pathlib import Path
from typing import Optional

from pyspark.sql import SparkSession
from src.utils.pipeline import PipelineConfig, create_pipeline_main_function
from src.utils.transformers import LegalMetadataTransformer


# Create the main function using the generic pipeline factory
main = create_pipeline_main_function(LegalMetadataTransformer)


if __name__ == "__main__":
    app_name = Path(__file__).stem
    batch_id = time.strftime("%Y%m%d")  # Use date format for batch_id

    main(
        namespace="legal",
        table_name="docs_metadata",
        file_path_pattern="s3a://raw/docs/legal/**/**/metadata/*.json",
        app_name=app_name,
        batch_id=batch_id,
        spark_session=None,  # Will create new session
        temp_storage_path="s3a://temp/legal_metadata_raw",
        worker_memory_mb=1024,  # Full 1GB worker memory
        memory_safety_factor=0.6,  # 60% of worker memory for safety
        processing_overhead_factor=3.0,  # Processing uses 3x raw data size
        extraction_rules={"date": r"(\d{8})"},  # Extract date from file paths
        mode="json",
    )
