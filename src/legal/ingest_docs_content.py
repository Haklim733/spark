#!/usr/bin/env python3
"""
Legal Documents Content Raw Ingestion Pipeline (ELT Approach)
Loads raw legal document content files from S3 into legal.docs_content table
Uses generic pipeline pattern with memory-aware checkpoint-based partitioning
"""
import time
from pathlib import Path

from src.utils.pipeline import create_pipeline_main_function
from src.utils.transformers import LegalContentTransformer


# Create the main function using the generic pipeline factory
main = create_pipeline_main_function(LegalContentTransformer)


if __name__ == "__main__":
    app_name = Path(__file__).stem
    batch_id = time.strftime("%Y%m%d")  # Use date format for batch_id

    main(
        namespace="legal",
        table_name="docs_content",
        file_path_pattern="s3a://raw/docs/legal/**/**/content/*.txt",
        app_name=app_name,
        batch_id=batch_id,
        spark_session=None,  # Will create new session
        temp_storage_path="s3a://temp/legal_content_raw",
        worker_memory_mb=1024,  # Full 1GB worker memory
        memory_safety_factor=0.6,  # 60% of worker memory for safety
        processing_overhead_factor=3.0,  # Processing uses 3x raw data size
        extraction_rules={"date": r"(\d{8})"},  # Extract date from file paths
        mode="text",  # Content files are text files
    )