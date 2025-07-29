#!/usr/bin/env python3
"""
Dagster Assets for Legal Documents Ingestion Pipeline
Uses generic pipeline pattern for decomposable execution
"""

from src.dagster.pipeline import PipelineAssetConfig, create_pipeline_assets
from src.utils.transformers import LegalMetadataTransformer, LegalContentTransformer


class LegalDocsConfig(PipelineAssetConfig):
    """Configuration for legal documents ingestion"""

    # File path patterns - override defaults
    content_pattern: str = "s3a://raw/docs/legal/**/**/content/*.txt"
    metadata_pattern: str = "s3a://raw/docs/legal/**/**/metadata/*.json"

    # Database configuration - override defaults
    namespace: str = "legal"
    content_table: str = "docs_content"
    metadata_table: str = "docs_metadata"

    # Processing configuration - use defaults from parent
    app_name_prefix: str = "dagster_legal_ingestion"


# Create assets for content pipeline
content_assets = create_pipeline_assets(
    transformer_class=LegalContentTransformer,
    group_name="legal_content_ingestion",
    asset_names=["legal_docs_content"],
)

# Create assets for metadata pipeline
metadata_assets = create_pipeline_assets(
    transformer_class=LegalMetadataTransformer,
    group_name="legal_metadata_ingestion",
    asset_names=["legal_docs_metadata"],
)

# Combine all assets
legal_ingestion_assets = content_assets + metadata_assets

# Export individual assets for backward compatibility
legal_docs_content_files = content_assets[0]  # discovery
legal_docs_content_processed = content_assets[1]  # processing
legal_docs_content_validation = content_assets[2]  # validation
legal_docs_content_summary = content_assets[3]  # summary

legal_docs_metadata_files = metadata_assets[0]  # discovery
legal_docs_metadata_processed = metadata_assets[1]  # processing
legal_docs_metadata_validation = metadata_assets[2]  # validation
legal_docs_metadata_summary = metadata_assets[3]  # summary
