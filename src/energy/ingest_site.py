#!/usr/bin/env python3
"""
Site Data Processing Pipeline
Processes site reference data and inserts into Iceberg site table using generic pipeline
"""
import time
from pathlib import Path
from typing import Optional

from pyspark.sql import SparkSession
from src.utils.pipeline import PipelineConfig, create_pipeline_main_function
from src.utils.transformers import EnergySiteTransformer


# Create the main function using the generic pipeline factory
main = create_pipeline_main_function(EnergySiteTransformer)


if __name__ == "__main__":
    app_name = Path(__file__).stem
    job_id = generate_job_id(app_name)
    main(
        namespace="energy",
        table_name="pv_site",
        file_path_pattern="s3a://raw/site/*.parquet",
        app_name=app_name,
        job_id=job_id,
    )
