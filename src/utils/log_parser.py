#!/usr/bin/env python3
"""
Enhanced Log Parser for Spark Logs
Preserves all correlation tracking and complex metrics extraction
"""

import json
import os
import glob
import time
import uuid
from collections import defaultdict
from typing import Dict, List, Any, Optional
from datetime import datetime
import builtins

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import *


class LogParser:
    """Enhanced Spark log parser with Iceberg integration and correlation tracking"""

    def __init__(
        self,
        job_id: str,
        spark_logs_dir: str = "./spark-logs",
        dagster_run_id: Optional[str] = None,
    ):
        self.spark_logs_dir = spark_logs_dir
        self.dagster_run_id = dagster_run_id or f"dagster_run_{int(time.time())}"
        self.job_id = job_id
        self.parser_version = "2.0.0"

        # Storage for parsed log entries
        self.parsed_logs = []

        # Correlation tracking
        self.job_correlations = defaultdict(list)
        self.application_correlations = defaultdict(list)

    def discover_log_files(self) -> Dict[str, List[str]]:
        """Discover all available log files"""
        print(f"🔍 Discovering log files in {self.spark_logs_dir}")

        log_files = {
            "event_logs": [],
            "app_logs": [],
            "executor_logs": [],
            "history_logs": [],
            "ui_logs": [],
        }

        # Find event logs (JSON format)
        event_pattern = os.path.join(self.spark_logs_dir, "**", "*.json")
        log_files["event_logs"] = glob.glob(event_pattern, recursive=True)

        # Find app logs from Logger
        app_pattern = os.path.join(self.spark_logs_dir, "app", "**", "*.log")
        log_files["app_logs"] = glob.glob(app_pattern, recursive=True)

        # Find executor logs
        executor_pattern = os.path.join(
            self.spark_logs_dir, "**", "executor", "*", "stdout"
        )
        log_files["executor_logs"] = glob.glob(executor_pattern, recursive=True)

        # Add additional patterns for comprehensive discovery
        additional_patterns = {
            "history_logs": os.path.join(self.spark_logs_dir, "**/history/*.json"),
            "ui_logs": os.path.join(self.spark_logs_dir, "**/ui/**/*.log"),
        }

        for log_type, pattern in additional_patterns.items():
            log_files[log_type] = glob.glob(pattern, recursive=True)

        total_files = builtins.sum(len(files) for files in log_files.values())
        print(f" Found {total_files} log files across {len(log_files)} categories")

        return log_files

    def parse_event_logs(self, event_log_files: List[str]) -> List[Dict[str, Any]]:
        """Parse Spark event logs into structured format"""
        parsed_events = []

        for log_file in event_log_files:
            print(f" Parsing event log: {os.path.basename(log_file)}")

            try:
                with open(log_file, "r", encoding="utf-8", errors="ignore") as f:
                    for line_num, line in enumerate(f, 1):
                        if not line.strip():
                            continue

                        try:
                            event = json.loads(line.strip())
                            parsed_event = self._parse_event_log_entry(
                                event, log_file, line_num
                            )
                            if parsed_event:
                                parsed_events.append(parsed_event)

                        except json.JSONDecodeError:
                            continue

            except Exception as e:
                print(f"❌ Error parsing event log {log_file}: {e}")

        print(f"✅ Parsed {len(parsed_events)} event log entries")
        return parsed_events

    def _parse_event_log_entry(
        self, event: Dict[str, Any], log_file: str, line_num: int
    ) -> Optional[Dict[str, Any]]:
        """Parse individual event log entry"""
        event_type = event.get("Event", "")

        if not event_type:
            return None

        base_entry = {
            "log_entry_id": str(uuid.uuid4()),
            "log_source": "event_log",
            "log_file_path": log_file,
            "log_line_number": line_num,
            "raw_log_line": json.dumps(event),
            "parsed_json_data": json.dumps(event),
            "parsed_at": datetime.utcnow(),
            "parser_version": self.parser_version,
            "dagster_run_id": self.dagster_run_id,
        }

        # Parse based on event type
        if event_type == "SparkListenerJobStart":
            return self._parse_job_start_event(event, base_entry)
        elif event_type == "SparkListenerJobEnd":
            return self._parse_job_end_event(event, base_entry)
        elif event_type == "SparkListenerStageCompleted":
            return self._parse_stage_completed_event(event, base_entry)
        elif event_type == "SparkListenerTaskEnd":
            return self._parse_task_end_event(event, base_entry)
        else:
            # Generic event parsing
            base_entry.update(
                {
                    "log_type": event_type.replace("SparkListener", "").lower(),
                    "log_level": "info",
                    "log_timestamp": self._extract_timestamp_from_event(event),
                }
            )
            return base_entry

    def _parse_job_start_event(
        self, event: Dict[str, Any], base_entry: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Parse SparkListenerJobStart event"""
        job_id = str(event.get("Job ID", ""))
        properties = event.get("Properties", {})

        entry = base_entry.copy()
        entry.update(
            {
                "spark_job_id": job_id,
                "log_type": "job_start",
                "log_level": "info",
                "log_timestamp": datetime.fromtimestamp(
                    event.get("Submission Time", 0) / 1000
                ),
                "start_time": datetime.fromtimestamp(
                    event.get("Submission Time", 0) / 1000
                ),
                "job_group": properties.get("spark.jobGroup.id", ""),
                "operation_name": properties.get("spark.job.description", ""),
                "app_name": properties.get("spark.app.name", ""),
                "status": "running",
            }
        )

        # Track stages
        stage_ids = [stage["Stage ID"] for stage in event.get("Stage Infos", [])]
        if stage_ids:
            entry["custom_metrics"] = {"stage_ids": ",".join(map(str, stage_ids))}

        # Add to correlation tracking
        self.job_correlations[job_id].append(entry["log_entry_id"])

        return entry

    def _parse_job_end_event(
        self, event: Dict[str, Any], base_entry: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Parse SparkListenerJobEnd event"""
        job_id = str(event.get("Job ID", ""))
        completion_time = event.get("Completion Time", 0)

        entry = base_entry.copy()
        entry.update(
            {
                "spark_job_id": job_id,
                "log_type": "job_end",
                "log_level": "info",
                "log_timestamp": datetime.fromtimestamp(completion_time / 1000),
                "end_time": datetime.fromtimestamp(completion_time / 1000),
                "status": (
                    "completed"
                    if event.get("Job Result", {}).get("Result") == "JobSucceeded"
                    else "failed"
                ),
            }
        )

        if entry["status"] == "failed":
            entry.update(
                {
                    "log_level": "error",
                    "error_type": "job_failure",
                    "error_message": str(event.get("Job Result", {})),
                }
            )

        # Add to correlation tracking
        self.job_correlations[job_id].append(entry["log_entry_id"])

        return entry

    def _parse_stage_completed_event(
        self, event: Dict[str, Any], base_entry: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Parse SparkListenerStageCompleted event"""
        stage_info = event.get("Stage Info", {})
        stage_id = stage_info.get("Stage ID")

        entry = base_entry.copy()
        entry.update(
            {
                "spark_stage_id": stage_id,
                "log_type": "stage_completed",
                "log_level": "info",
                "log_timestamp": datetime.fromtimestamp(
                    stage_info.get("Completion Time", 0) / 1000
                ),
                "start_time": datetime.fromtimestamp(
                    stage_info.get("Submission Time", 0) / 1000
                ),
                "end_time": datetime.fromtimestamp(
                    stage_info.get("Completion Time", 0) / 1000
                ),
                "operation_name": stage_info.get("Stage Name", ""),
                "status": "completed",
            }
        )

        # Calculate duration
        if stage_info.get("Completion Time") and stage_info.get("Submission Time"):
            duration = stage_info["Completion Time"] - stage_info["Submission Time"]
            entry["duration_ms"] = duration

        # Parse shuffle metrics from accumulables
        shuffle_metrics = self._extract_shuffle_metrics(
            stage_info.get("Accumulables", [])
        )
        entry.update(shuffle_metrics)

        return entry

    def _parse_task_end_event(
        self, event: Dict[str, Any], base_entry: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Parse SparkListenerTaskEnd event"""
        task_info = event.get("Task Info", {})
        task_metrics = event.get("Task Metrics", {})

        entry = base_entry.copy()
        entry.update(
            {
                "spark_stage_id": event.get("Stage ID"),
                "spark_task_id": task_info.get("Task ID"),
                "log_type": "task_end",
                "log_level": "info",
                "log_timestamp": datetime.fromtimestamp(
                    task_info.get("Finish Time", 0) / 1000
                ),
                "start_time": datetime.fromtimestamp(
                    task_info.get("Launch Time", 0) / 1000
                ),
                "end_time": datetime.fromtimestamp(
                    task_info.get("Finish Time", 0) / 1000
                ),
                "task_executor_id": task_info.get("Executor ID", ""),
                "status": "completed",
            }
        )

        # Calculate task duration
        if task_info.get("Finish Time") and task_info.get("Launch Time"):
            duration = task_info["Finish Time"] - task_info["Launch Time"]
            entry.update(
                {
                    "task_duration_ms": duration,
                    "duration_ms": duration,
                }
            )

        # Parse task metrics
        if task_metrics:
            entry.update(self._extract_task_metrics(task_metrics))

        return entry

    def _extract_shuffle_metrics(
        self, accumulables: List[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Extract shuffle metrics from accumulables"""
        metrics = {}

        for acc in accumulables:
            name = acc.get("Name", "").lower()
            value = acc.get("Value", 0)

            try:
                value = int(value) if isinstance(value, str) else int(value)
            except (ValueError, TypeError):
                value = 0

            if "shuffle.read" in name and "bytes" in name:
                metrics["shuffle_read_bytes"] = (
                    metrics.get("shuffle_read_bytes", 0) + value
                )
            elif "shuffle.write" in name and "bytes" in name:
                metrics["shuffle_write_bytes"] = (
                    metrics.get("shuffle_write_bytes", 0) + value
                )
            elif "shuffle.read" in name and "records" in name:
                metrics["shuffle_read_records"] = (
                    metrics.get("shuffle_read_records", 0) + value
                )
            elif "shuffle.write" in name and "records" in name:
                metrics["shuffle_write_records"] = (
                    metrics.get("shuffle_write_records", 0) + value
                )
            elif "shuffle.write.time" in name:
                metrics["shuffle_write_time_ns"] = (
                    metrics.get("shuffle_write_time_ns", 0) + value
                )
            elif "shuffle.read" in name and "wait" in name:
                metrics["shuffle_read_wait_time_ns"] = (
                    metrics.get("shuffle_read_wait_time_ns", 0) + value
                )

        return metrics

    def _extract_task_metrics(self, task_metrics: Dict[str, Any]) -> Dict[str, Any]:
        """Extract task-level metrics"""
        metrics = {}

        # Memory metrics
        if "Memory Bytes Spilled" in task_metrics:
            metrics["memory_spilled_bytes"] = task_metrics["Memory Bytes Spilled"]
        if "Disk Bytes Spilled" in task_metrics:
            metrics["disk_spilled_bytes"] = task_metrics["Disk Bytes Spilled"]

        # GC metrics
        if "JVM GC Time" in task_metrics:
            metrics["task_gc_time_ms"] = task_metrics["JVM GC Time"]

        # Result size
        if "Result Size" in task_metrics:
            metrics["task_result_size_bytes"] = task_metrics["Result Size"]

        return metrics

    def parse_hybrid_logs(self, log_files: List[str]) -> List[Dict[str, Any]]:
        """Parse hybrid logs (app logs and executor logs)"""
        print(f"🔧 Parsing {len(log_files)} hybrid log files")

        parsed_logs = []

        for log_file in log_files:
            try:
                with open(log_file, "r", encoding="utf-8", errors="ignore") as f:
                    for line_num, line in enumerate(f, 1):
                        if not line.strip():
                            continue

                        # Parse JSON log entries
                        try:
                            if "{" in line and "}" in line:
                                json_start = line.find("{")
                                json_str = line[json_start:]
                                data = json.loads(json_str)

                                parsed_entry = self._parse_hybrid_log_entry(
                                    data, log_file, line_num
                                )
                                if parsed_entry:
                                    parsed_logs.append(parsed_entry)

                        except json.JSONDecodeError:
                            continue

            except Exception as e:
                print(f"❌ Error parsing hybrid log {log_file}: {e}")

        print(f"✅ Parsed {len(parsed_logs)} hybrid log entries")
        return parsed_logs

    def _parse_hybrid_log_entry(
        self, data: Dict[str, Any], log_file: str, line_num: int
    ) -> Optional[Dict[str, Any]]:
        """Parse individual hybrid log entry"""
        base_entry = {
            "log_entry_id": str(uuid.uuid4()),
            "log_source": "hybrid_logger",
            "log_file_path": log_file,
            "log_line_number": line_num,
            "log_timestamp": self._parse_timestamp(data.get("timestamp", "")),
            "raw_log_line": json.dumps(data),
            "parsed_json_data": json.dumps(data),
            "parsed_at": datetime.utcnow(),
            "parser_version": self.parser_version,
            "dagster_run_id": self.dagster_run_id,
        }

        # Extract common fields
        if "job_id" in data:
            base_entry["spark_job_id"] = str(data["job_id"])
        if "operation" in data:
            base_entry["operation_name"] = data["operation"]
        if "status" in data:
            base_entry["status"] = data["status"]

        # Determine log type and level
        if "exception" in data or "error" in data:
            base_entry.update(
                {
                    "log_type": "error",
                    "log_level": "error",
                    "error_message": data.get(
                        "exception", data.get("error", "Unknown error")
                    ),
                }
            )
        elif "duration_seconds" in data:
            base_entry.update(
                {
                    "log_type": "performance_metric",
                    "log_level": "info",
                    "duration_ms": int(data["duration_seconds"] * 1000),
                }
            )
        else:
            base_entry.update(
                {
                    "log_type": "operation",
                    "log_level": "info",
                }
            )

        return base_entry

    def correlate_logs_by_job_id(
        self, all_logs: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """Correlate logs by job_id and add correlation metadata"""
        print(f"🔗 Correlating {len(all_logs)} log entries by job_id")

        # Group logs by job_id
        job_groups = defaultdict(list)
        for log_entry in all_logs:
            job_id = log_entry.get("spark_job_id")
            if job_id:
                job_groups[job_id].append(log_entry)

        # Add correlation metadata
        for job_id, job_logs in job_groups.items():
            if len(job_logs) > 1:
                # Sort by timestamp
                job_logs.sort(key=lambda x: x.get("log_timestamp", datetime.min))

                # Add correlation info to each log
                for i, log_entry in enumerate(job_logs):
                    if "custom_metrics" not in log_entry:
                        log_entry["custom_metrics"] = {}

                    log_entry["custom_metrics"].update(
                        {
                            "correlated_job_id": job_id,
                            "correlation_sequence": str(i),
                            "total_correlated_logs": str(len(job_logs)),
                        }
                    )

        print(f"✅ Found {len(job_groups)} unique job IDs with correlations")
        return all_logs

    def _extract_timestamp_from_event(self, event: Dict[str, Any]) -> datetime:
        """Extract timestamp from event data"""
        timestamp_fields = ["Timestamp", "Submission Time", "Completion Time"]

        for field in timestamp_fields:
            if field in event:
                return datetime.fromtimestamp(event[field] / 1000)

        return datetime.utcnow()

    def _parse_timestamp(self, timestamp_str: str) -> datetime:
        """Parse timestamp string into datetime"""
        if not timestamp_str or timestamp_str == "unknown":
            return datetime.utcnow()

        # Try different timestamp formats
        formats = [
            "%Y-%m-%d %H:%M:%S",
            "%m/%d/%Y %H:%M:%S",
            "%H:%M:%S",
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-%dT%H:%M:%S.%f",
        ]

        for fmt in formats:
            try:
                return datetime.strptime(timestamp_str, fmt)
            except ValueError:
                continue

        return datetime.utcnow()

    def save_to_iceberg(
        self,
        logs: List[Dict[str, Any]],
        spark_session: SparkSession,
        table_name: str = "dataops.logs",
    ) -> Dict[str, Any]:
        """Save parsed logs to Iceberg table"""
        if not logs:
            return {"records_inserted": 0, "status": "no_data"}

        print(f" Saving {len(logs)} log entries to {table_name}")

        try:
            # Convert to Spark DataFrame with proper schema
            df = self._create_spark_dataframe(logs, spark_session)

            # Add distributed processing metadata for performance analysis
            from pyspark.sql.functions import spark_partition_id, lit
            
            # For logs, we use a simple incrementing memory_aware_partition_id
            # since logs don't use the file-based checkpoint partitioning
            df_with_partitions = df.withColumn("spark_partition_id", spark_partition_id()) \
                                  .withColumn("memory_aware_partition_id", lit("log_partition_0"))

            # Write to Iceberg table
            df_with_partitions.writeTo(table_name).option("write-audit-publish", "true").append()

            result = {
                "records_inserted": len(logs),
                "status": "success",
                "table_name": table_name,
                "unique_job_ids": len(
                    set(
                        log.get("spark_job_id")
                        for log in logs
                        if log.get("spark_job_id")
                    )
                ),
                "log_sources": list(set(log.get("log_source") for log in logs)),
                "log_types": list(set(log.get("log_type") for log in logs)),
            }

            print(f"✅ Successfully saved {len(logs)} records to {table_name}")
            return result

        except Exception as e:
            print(f"❌ Error saving to Iceberg: {e}")
            return {"records_inserted": 0, "status": "failed", "error": str(e)}

    def _create_spark_dataframe(
        self, logs: List[Dict[str, Any]], spark_session: SparkSession
    ) -> DataFrame:
        """Create Spark DataFrame from parsed logs with comprehensive schema"""

        # Comprehensive schema matching the original SparkLogParser
        schema = StructType(
            [
                StructField("log_entry_id", StringType(), True),
                StructField("spark_job_id", StringType(), True),
                StructField("spark_application_id", StringType(), True),
                StructField("spark_stage_id", IntegerType(), True),
                StructField("spark_task_id", LongType(), True),
                StructField("log_source", StringType(), True),
                StructField("log_type", StringType(), True),
                StructField("log_level", StringType(), True),
                StructField("log_timestamp", TimestampType(), True),
                StructField("log_file_path", StringType(), True),
                StructField("log_line_number", IntegerType(), True),
                StructField("operation_name", StringType(), True),
                StructField("job_group", StringType(), True),
                StructField("app_name", StringType(), True),
                StructField("duration_ms", LongType(), True),
                StructField("start_time", TimestampType(), True),
                StructField("end_time", TimestampType(), True),
                StructField("shuffle_read_bytes", LongType(), True),
                StructField("shuffle_write_bytes", LongType(), True),
                StructField("shuffle_read_records", LongType(), True),
                StructField("shuffle_write_records", LongType(), True),
                StructField("shuffle_write_time_ns", LongType(), True),
                StructField("shuffle_read_wait_time_ns", LongType(), True),
                StructField("memory_spilled_bytes", LongType(), True),
                StructField("disk_spilled_bytes", LongType(), True),
                StructField("executor_memory_usage_bytes", LongType(), True),
                StructField("task_duration_ms", LongType(), True),
                StructField("task_executor_id", StringType(), True),
                StructField("task_result_size_bytes", LongType(), True),
                StructField("task_gc_time_ms", LongType(), True),
                StructField(
                    "custom_metrics", MapType(StringType(), StringType()), True
                ),
                StructField("data_skew_ratio", DoubleType(), True),
                StructField("record_count", LongType(), True),
                StructField("unique_keys", LongType(), True),
                StructField("max_key_frequency", LongType(), True),
                StructField("executor_count", IntegerType(), True),
                StructField("executor_cores", IntegerType(), True),
                StructField("driver_memory_mb", IntegerType(), True),
                StructField("executor_memory_mb", IntegerType(), True),
                StructField("shuffle_partitions", IntegerType(), True),
                StructField("system_memory_percent", DoubleType(), True),
                StructField("system_memory_available_gb", DoubleType(), True),
                StructField("system_cpu_percent", DoubleType(), True),
                StructField("gc_objects_count", LongType(), True),
                StructField("gc_objects_growth", LongType(), True),
                StructField("status", StringType(), True),
                StructField("error_type", StringType(), True),
                StructField("error_message", StringType(), True),
                StructField("error_stack_trace", StringType(), True),
                StructField("business_event_type", StringType(), True),
                StructField(
                    "business_event_data", MapType(StringType(), StringType()), True
                ),
                StructField("source_file_size_bytes", LongType(), True),
                StructField("target_table", StringType(), True),
                StructField("processing_batch_id", StringType(), True),
                StructField("execution_plan_complexity", StringType(), True),
                StructField("adaptive_query_enabled", BooleanType(), True),
                StructField("broadcast_join_used", BooleanType(), True),
                StructField("raw_log_line", StringType(), True),
                StructField("parsed_json_data", StringType(), True),
                StructField("parsed_at", TimestampType(), True),
                StructField("parser_version", StringType(), True),
                StructField("dagster_run_id", StringType(), True),
                StructField("spark_partition_id", IntegerType(), True),
                StructField("memory_aware_partition_id", StringType(), True),
                StructField("task_execution_id", LongType(), True),
            ]
        )

        # Create DataFrame
        df = spark_session.createDataFrame(logs, schema)
        return df

    def parse_all_logs(self) -> List[Dict[str, Any]]:
        """Parse all available logs and return correlated results"""
        print(f"🚀 Starting comprehensive log parsing from {self.spark_logs_dir}")

        # Discover all log files
        log_files = self.discover_log_files()

        all_parsed_logs = []

        # Parse event logs
        if log_files.get("event_logs"):
            event_logs = self.parse_event_logs(log_files["event_logs"])
            all_parsed_logs.extend(event_logs)

        # Parse hybrid logs (app logs and executor logs)
        hybrid_log_files = log_files.get("app_logs", []) + log_files.get(
            "executor_logs", []
        )
        if hybrid_log_files:
            hybrid_logs = self.parse_hybrid_logs(hybrid_log_files)
            all_parsed_logs.extend(hybrid_logs)

        # Correlate logs by job_id
        correlated_logs = self.correlate_logs_by_job_id(all_parsed_logs)

        print(f"🎯 Parsing complete: {len(correlated_logs)} total log entries")
        return correlated_logs

    def get_parsing_summary(self, logs: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Generate summary statistics from parsed logs"""
        if not logs:
            return {"total_logs": 0}

        summary = {
            "total_logs": len(logs),
            "unique_job_ids": len(
                set(log.get("spark_job_id") for log in logs if log.get("spark_job_id"))
            ),
            "log_sources": list(set(log.get("log_source") for log in logs)),
            "log_types": list(set(log.get("log_type") for log in logs)),
            "date_range": {
                "earliest": builtins.min(
                    log.get("log_timestamp", datetime.max) for log in logs
                ),
                "latest": builtins.max(
                    log.get("log_timestamp", datetime.min) for log in logs
                ),
            },
            "error_count": len(
                [log for log in logs if log.get("log_level") == "error"]
            ),
            "performance_issues": len(
                [log for log in logs if log.get("data_skew_ratio", 0) > 5]
            ),
        }

        return summary
