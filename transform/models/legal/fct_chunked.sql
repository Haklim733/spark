{{ config(
    materialized='view',
    database='iceberg' 
) }}

with source_data as (
    select 
        document_id,
        document_type,
        raw_text,
        generated_at,
        file_path,
        source,
        language,
        file_size,
        method,
        schema_version,
        metadata_file_path,
        batch_id,
        job_id
    from {{ source('legal', 'documents_snapshot') }}
    where raw_text is not null 
      and length(raw_text) > 0
)

{# chunked_text as (
    select 
        document_id,
        document_type,
        generated_at,
        file_path,
        source,
        language,
        file_size,
        method,
        schema_version,
        metadata_file_path,
        batch_id,
        job_id,
        -- Split raw_text into chunks of approximately 1000 characters
        -- This creates overlapping chunks for better context preservation
        case 
            when length(raw_text) <= 1000 then raw_text
            else substring(raw_text, 1, 1000)
        end as chunk_1,
        case 
            when length(raw_text) <= 1000 then null
            when length(raw_text) <= 2000 then substring(raw_text, 501, 1000)
            else substring(raw_text, 501, 1000)
        end as chunk_2,
        case 
            when length(raw_text) <= 2000 then null
            when length(raw_text) <= 3000 then substring(raw_text, 1001, 1000)
            else substring(raw_text, 1001, 1000)
        end as chunk_3,
        case 
            when length(raw_text) <= 3000 then null
            when length(raw_text) <= 4000 then substring(raw_text, 1501, 1000)
            else substring(raw_text, 1501, 1000)
        end as chunk_4,
        case 
            when length(raw_text) <= 4000 then null
            else substring(raw_text, 2001, 1000)
        end as chunk_5,
        -- Calculate total chunks needed
        ceiling(length(raw_text) / 1000.0) as total_chunks,
        -- Original text length
        length(raw_text) as original_text_length,
        -- Data quality metrics
        case 
            when raw_text is not null and length(raw_text) > 0 
                 and document_id is not null 
                 and generated_at is not null then 'valid'
            else 'invalid'
        end as data_quality_status
    from source_data
),

final as (
    select 
        document_id,
        document_type,
        generated_at,
        file_path,
        source,
        language,
        file_size,
        method,
        schema_version,
        metadata_file_path,
        batch_id,
        job_id,
        chunk_1,
        chunk_2,
        chunk_3,
        chunk_4,
        chunk_5,
        total_chunks,
        original_text_length,
        data_quality_status,
        -- Add chunk-specific metadata
        case when chunk_1 is not null then 1 else 0 end as has_chunk_1,
        case when chunk_2 is not null then 1 else 0 end as has_chunk_2,
        case when chunk_3 is not null then 1 else 0 end as has_chunk_3,
        case when chunk_4 is not null then 1 else 0 end as has_chunk_4,
        case when chunk_5 is not null then 1 else 0 end as has_chunk_5,
        -- Add processing timestamp
        current_timestamp() as processed_at
    from chunked_text
    where data_quality_status = 'valid'
) #}

select * from source_data LIMIT 10