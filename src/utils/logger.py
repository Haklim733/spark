#!/usr/bin/env python3
"""
Simplified Logger for Spark Applications
Uses standard Python logging with JSON output
"""

import json
import logging
import time
import os
import uuid
from typing import Dict, Any, Optional
from datetime import datetime
from pyspark.sql import SparkSession
from contextlib import contextmanager


def generate_job_id(app_name: str):
    return f"{app_name}_{int(time.time())}"


def _safe_json_serialize(obj):
    """Safely serialize objects for JSON logging"""
    if hasattr(obj, "__call__"):
        return f"<function {obj.__name__}>"
    elif hasattr(obj, "item"):
        try:
            return obj.item()
        except:
            return str(obj)
    elif str(type(obj)).startswith("<class 'numpy.") or str(type(obj)).startswith(
        "<class 'pandas."
    ):
        try:
            return obj.item() if hasattr(obj, "item") else str(obj)
        except:
            return str(obj)
    elif (
        "int64" in str(type(obj))
        or "int32" in str(type(obj))
        or "int16" in str(type(obj))
    ):
        return int(obj)
    elif "float64" in str(type(obj)) or "float32" in str(type(obj)):
        return float(obj)
    elif "bool_" in str(type(obj)):
        return bool(obj)
    elif hasattr(obj, "__dict__"):
        return str(obj)
    else:
        return obj


class Logger:
    """Simplified logger for Spark applications"""

    def __init__(
        self,
        spark: Optional[SparkSession] = None,
        app_name: str = "App",
        job_id: str = None,
    ):
        self.app_name = app_name
        self.spark = spark

        # Generate job ID
        self.job_id = job_id or uuid.uuid4().hex

        # Setup log directory
        self.spark_logs_dir = os.getenv("SPARK_LOGS_DIR", "./spark-logs")
        self.log_dir = os.path.join(self.spark_logs_dir, "app", app_name)
        os.makedirs(self.log_dir, exist_ok=True)

        # Setup Python logger
        self.logger = self._setup_logger()

        # Log storage for file export
        self.log_entries = []

    def _setup_logger(self) -> logging.Logger:
        """Setup simple file and console logging"""
        logger = logging.getLogger(f"{self.app_name}.{self.job_id}")
        logger.setLevel(logging.INFO)

        if not logger.handlers:
            console_handler = logging.StreamHandler()
            console_formatter = logging.Formatter(
                "%(asctime)s - %(levelname)s - %(message)s"
            )
            console_handler.setFormatter(console_formatter)
            logger.addHandler(console_handler)

            # Use job_id in filename
            log_file = os.path.join(self.log_dir, f"{self.job_id}.log")
            file_handler = logging.FileHandler(log_file)
            file_formatter = logging.Formatter(
                "%(asctime)s - %(levelname)s - %(message)s"
            )
            file_handler.setFormatter(file_formatter)
            logger.addHandler(file_handler)

            logger.propagate = False

        return logger

    def _safe_serialize_metrics(self, metrics: Dict[str, Any]) -> Dict[str, Any]:
        """Recursively serialize metrics to ensure JSON compatibility"""
        serialized = {}
        for key, value in metrics.items():
            if isinstance(value, dict):
                serialized[key] = self._safe_serialize_metrics(value)
            elif isinstance(value, list):
                serialized[key] = [
                    (
                        self._safe_serialize_metrics(item)
                        if isinstance(item, dict)
                        else _safe_json_serialize(item)
                    )
                    for item in value
                ]
            else:
                serialized[key] = _safe_json_serialize(value)
        return serialized

    def log(self, operation: str, status: str, metrics: Dict[str, Any]) -> None:
        """Simple logging with metrics"""
        # Safely serialize metrics
        safe_metrics = self._safe_serialize_metrics(metrics)

        log_entry = {
            "timestamp": datetime.utcnow().isoformat(),
            "job_id": self.job_id,
            "operation": operation,
            "status": status,
            **safe_metrics,
        }

        self.log_entries.append(log_entry)

        # Log to file as JSON
        if status == "error":
            self.logger.error(json.dumps(log_entry))
        else:
            self.logger.info(json.dumps(log_entry))

    def start_operation(
        self, job_group: str, operation: str, context: Dict[str, Any] = None
    ):
        """Start timing an operation"""
        start_time = time.time()
        self.operation_start_times = getattr(self, "operation_start_times", {})
        self.operation_start_times[operation] = start_time

        start_metrics = {
            "operation": operation,
            "job_group": job_group,
            "start_time": start_time,
            "context": context or {},
        }

        self.log("operation_start", "info", start_metrics)
        print(f"🚀 Starting {operation}")

    def end_operation(self, operation: str, result_metrics: Dict[str, Any] = None):
        """End timing an operation"""
        if (
            not hasattr(self, "operation_start_times")
            or operation not in self.operation_start_times
        ):
            return

        end_time = time.time()
        duration = end_time - self.operation_start_times[operation]

        performance_metrics = {
            "operation": operation,
            "duration_seconds": round(duration, 2),
            "result_metrics": result_metrics or {},
        }

        self.log("operation_end", "info", performance_metrics)
        print(f"✅ Completed {operation} in {duration:.2f} seconds")

        del self.operation_start_times[operation]

    def get_log_entries(self) -> list:
        """Get all logged entries for export"""
        return self.log_entries

    def shutdown(self):
        """Simple cleanup"""
        print(
            f"📝 Logger shutdown for {self.app_name} - {len(self.log_entries)} entries logged"
        )

        for handler in self.logger.handlers:
            handler.close()
            self.logger.removeHandler(handler)

    def __enter__(self):
        """Context manager entry"""
        print(f"🎯 Starting {self.app_name} - job_id: {self.job_id}")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit"""
        if exc_type is not None:
            self.log("exception", "error", {"exception": str(exc_val)})
        self.shutdown()

    @contextmanager
    def operation(self, operation_name: str, job_group: str = "general"):
        """Simple context manager for timing operations"""
        self.start_operation(job_group, operation_name)
        result_metrics = {}

        try:
            yield result_metrics
        except Exception as e:
            result_metrics["error"] = str(e)
            result_metrics["failed"] = True
            raise
        finally:
            self.end_operation(operation_name, result_metrics)
