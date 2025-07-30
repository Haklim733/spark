-- Spark Logs Analysis Table
-- Stores parsed and correlated Spark logs from event logs, executor logs, driver logs
-- Designed to support comprehensive log analysis and performance monitoring

CREATE NAMESPACE IF NOT EXISTS dataops;
CREATE TABLE IF NOT EXISTS dataops.logs (
    -- Core identification and correlation
    log_entry_id STRING COMMENT 'Unique identifier for this log entry',
    spark_job_id STRING COMMENT 'Spark job ID for correlation across log types',
    spark_application_id STRING COMMENT 'Spark application ID',
    spark_stage_id INT COMMENT 'Spark stage ID (NULL for non-stage logs)',
    spark_task_id BIGINT COMMENT 'Spark task ID (NULL for non-task logs)',
    
    -- Log source and type
    log_source STRING COMMENT 'Source of the log: event_log, executor_stdout, executor_stderr, driver_log, worker_log, hybrid_logger',
    log_type STRING COMMENT 'Type of log entry: job_start, job_end, stage_completed, task_end, custom_metrics, business_event, performance_metrics, error',
    log_level STRING COMMENT 'Log level: info, warn, error, debug',
    
    -- Timing and location
    log_timestamp TIMESTAMP COMMENT 'Timestamp of the log entry',
    log_file_path STRING COMMENT 'Path to the source log file',
    log_line_number INT COMMENT 'Line number in the source log file',
    
    -- Job and operation context
    operation_name STRING COMMENT 'Name of the operation being performed',
    job_group STRING COMMENT 'Job group identifier from Spark configuration',
    app_name STRING COMMENT 'Application name that generated the log',
    
    -- Performance metrics
    duration_ms BIGINT COMMENT 'Duration in milliseconds (for completed operations)',
    start_time TIMESTAMP COMMENT 'Start time of the operation',
    end_time TIMESTAMP COMMENT 'End time of the operation',
    
    -- Shuffle and I/O metrics
    shuffle_read_bytes BIGINT COMMENT 'Bytes read during shuffle operations',
    shuffle_write_bytes BIGINT COMMENT 'Bytes written during shuffle operations',
    shuffle_read_records BIGINT COMMENT 'Records read during shuffle operations',
    shuffle_write_records BIGINT COMMENT 'Records written during shuffle operations',
    shuffle_write_time_ns BIGINT COMMENT 'Time spent writing shuffle data in nanoseconds',
    shuffle_read_wait_time_ns BIGINT COMMENT 'Time spent waiting for shuffle reads in nanoseconds',
    
    -- Memory and spill metrics
    memory_spilled_bytes BIGINT COMMENT 'Bytes spilled to disk due to memory pressure',
    disk_spilled_bytes BIGINT COMMENT 'Bytes spilled to disk',
    executor_memory_usage_bytes BIGINT COMMENT 'Executor memory usage in bytes',
    
    -- Task-level metrics
    task_duration_ms BIGINT COMMENT 'Task execution duration in milliseconds',
    task_executor_id STRING COMMENT 'Executor ID that ran the task',
    task_result_size_bytes BIGINT COMMENT 'Size of task result in bytes',
    task_gc_time_ms BIGINT COMMENT 'Time spent in garbage collection for the task',
    
    -- Custom metrics from Logger
    custom_metrics MAP<STRING, STRING> COMMENT 'Custom metrics as key-value pairs',
    data_skew_ratio DOUBLE COMMENT 'Data skew ratio for the operation',
    record_count BIGINT COMMENT 'Number of records processed',
    unique_keys BIGINT COMMENT 'Number of unique keys processed',
    max_key_frequency BIGINT COMMENT 'Maximum frequency of a key',
    
    -- Configuration and environment
    executor_count INT COMMENT 'Number of executors used',
    executor_cores INT COMMENT 'Number of cores per executor',
    driver_memory_mb INT COMMENT 'Driver memory in MB',
    executor_memory_mb INT COMMENT 'Executor memory in MB',
    shuffle_partitions INT COMMENT 'Number of shuffle partitions configured',
    
    -- System metrics
    system_memory_percent DOUBLE COMMENT 'System memory usage percentage',
    system_memory_available_gb DOUBLE COMMENT 'Available system memory in GB',
    system_cpu_percent DOUBLE COMMENT 'System CPU usage percentage',
    gc_objects_count BIGINT COMMENT 'Number of garbage collection objects',
    gc_objects_growth BIGINT COMMENT 'Growth in garbage collection objects',
    
    -- Error and status information
    status STRING COMMENT 'Status: success, failed, running, completed',
    error_type STRING COMMENT 'Type of error if applicable',
    error_message STRING COMMENT 'Error message if applicable',
    error_stack_trace STRING COMMENT 'Full stack trace for errors',
    
    -- Business events and context
    business_event_type STRING COMMENT 'Type of business event',
    business_event_data MAP<STRING, STRING> COMMENT 'Business event data as key-value pairs',
    
    -- File and processing metadata
    source_file_size_bytes BIGINT COMMENT 'Size of the source file being processed',
    target_table STRING COMMENT 'Target table for the operation',
    processing_batch_id STRING COMMENT 'Batch identifier for grouped operations',
    
    -- Execution plan and optimization
    execution_plan_complexity STRING COMMENT 'Complexity level of the execution plan: low, medium, high',
    adaptive_query_enabled BOOLEAN COMMENT 'Whether adaptive query execution was enabled',
    broadcast_join_used BOOLEAN COMMENT 'Whether broadcast join was used',
    
    -- Raw log content
    raw_log_line STRING COMMENT 'Original raw log line for reference',
    parsed_json_data STRING COMMENT 'Original JSON data if log was in JSON format',
    
    -- Audit and processing metadata
    parsed_at TIMESTAMP COMMENT 'When this log entry was parsed and inserted',
    parser_version STRING COMMENT 'Version of the log parser used',
    dagster_run_id STRING COMMENT 'Dagster run ID that processed this log',
    
    -- Distributed processing metadata
    spark_partition_id INTEGER COMMENT 'Spark partition that processed this record',
    memory_aware_partition_id STRING COMMENT 'Memory-aware partition ID for consistent processing',
    task_execution_id BIGINT COMMENT 'Unique task execution identifier for distributed debugging'
)
USING iceberg
PARTITIONED BY (date(log_timestamp), log_source, app_name)
TBLPROPERTIES (
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'snappy',
    'write.target-file-size-bytes' = '268435456',
    'write.metadata.compression-codec' = 'gzip',
    'write.metadata.metrics.default' = 'truncate(16)',
    'write.metadata.metrics.column.spark_job_id' = 'full',
    'write.metadata.metrics.column.spark_application_id' = 'full',
    'write.metadata.metrics.column.log_type' = 'full',
    'write.metadata.metrics.column.operation_name' = 'full',
    'write.merge.isolation-level' = 'snapshot',
    'comment' = 'Comprehensive Spark logs table with performance metrics, error tracking, and correlation capabilities'
);

ALTER TABLE dataops.logs CREATE BRANCH IF NOT EXISTS main; 