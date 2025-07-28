-- Legal Documents Content Table
-- Stores the actual text content of legal documents processed from S3
-- Partitioned by document_type and batch_id for optimal storage and retrieval

CREATE OR REPLACE TABLE legal.docs_content (
    -- Primary identification
    document_id STRING COMMENT 'Unique identifier for the legal document, matches legal_docs_metadata.document_id',
    document_type STRING COMMENT 'Type of legal document (contract, agreement, etc.)',
    
    -- Content data
    content STRING COMMENT 'Full text content of the legal document',
    generated_at TIMESTAMP COMMENT 'Timestamp when content was generated',
    
    -- File tracking
    file_path STRING COMMENT 'S3 path to the original content file',
    file_date STRING COMMENT 'Date of the original content file',
    
    
    -- Audit fields
    job_id STRING COMMENT 'Job identifier that processed this document', 
    partition_id STRING COMMENT 'Partition identifier',
    loaded_at TIMESTAMP COMMENT 'Record loaded timestamp',
    updated_at TIMESTAMP COMMENT 'Record last update timestamp'
    
)
USING ICEBERG
PARTITIONED BY ( file_date, partition_id ) 
TBLPROPERTIES (
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'snappy',
    'branch.enabled' = 'true',
    "write.wap.enabled" = 'true',
    'write.target-file-size-bytes' = '268435456',
    'write.metadata.metrics.default' = 'truncate(16)'
)
COMMENT 'Content table for legal documents containing the actual text data and processing information'; 

ALTER TABLE legal.docs CREATE BRANCH IF NOT EXISTS main;