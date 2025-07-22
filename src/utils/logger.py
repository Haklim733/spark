#!/usr/bin/env python3
"""
Simplified HybridLogger for Spark Connect environments
Focuses on essential metrics without over-engineering
"""

import json
import logging
import time
import os
import psutil
import gc
from typing import Dict, Any, Optional
from datetime import datetime
from pyspark.sql import SparkSession
from contextlib import contextmanager


def _safe_json_serialize(obj):
    """Safely serialize objects for JSON logging, handling non-serializable types"""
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


class HybridLogger:
    """Simplified logger for Spark Connect with essential performance metrics"""

    def __init__(
        self,
        spark: Optional[SparkSession] = None,
        app_name: str = "App",
        manage_spark: bool = False,
    ):
        self.app_name = app_name
        self.spark = spark
        self.manage_spark = manage_spark

        # Generate job ID
        self.job_id = f"{app_name}_{int(time.time())}"
        if spark is not None:
            try:
                self.job_id = spark.sparkContext.applicationId
            except Exception:
                pass  # Keep generated job_id for Spark Connect

        # Setup log directory
        self.log_dir = os.path.join("./spark-logs", "app", app_name)
        os.makedirs(self.log_dir, exist_ok=True)

        # Setup Python logger
        self.logger = self._setup_logger()

        # Log storage for file export
        self.log_entries = []

        # Performance tracking
        self.operation_start_times = {}
        self.gc_baseline = len(gc.get_objects())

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

            log_file = os.path.join(self.log_dir, f"{self.app_name}-operations.log")
            file_handler = logging.FileHandler(log_file)
            file_formatter = logging.Formatter("%(message)s")  # JSON only
            file_handler.setFormatter(file_formatter)
            logger.addHandler(file_handler)

            logger.propagate = False

        return logger

    def _get_system_metrics(self) -> Dict[str, Any]:
        """Get essential system metrics"""
        try:
            memory = psutil.virtual_memory()
            return {
                "system_memory_percent": memory.percent,
                "system_memory_available_gb": round(memory.available / (1024**3), 2),
                "system_cpu_percent": psutil.cpu_percent(interval=0.1),
                "gc_objects_count": len(gc.get_objects()),
                "gc_objects_growth": len(gc.get_objects()) - self.gc_baseline,
            }
        except:
            return {}

    def _get_spark_metrics(self) -> Dict[str, Any]:
        """Get essential Spark metrics (Spark Connect compatible)"""
        if not self.spark:
            return {}

        try:
            return {
                "spark_version": self.spark.version,
                "driver_memory": self.spark.conf.get("spark.driver.memory", "unknown"),
                "executor_memory": self.spark.conf.get(
                    "spark.executor.memory", "unknown"
                ),
                "max_executors": self.spark.conf.get(
                    "spark.dynamicAllocation.maxExecutors", "unknown"
                ),
                "adaptive_enabled": self.spark.conf.get(
                    "spark.sql.adaptive.enabled", "unknown"
                ),
            }
        except:
            return {}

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
        """Simple logging with basic performance metrics"""
        # Add basic metrics
        enhanced_metrics = {
            **metrics,
            **self._get_system_metrics(),
            **self._get_spark_metrics(),
        }

        # Safely serialize metrics
        safe_metrics = self._safe_serialize_metrics(enhanced_metrics)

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

        # Simple memory pressure warning
        mem_percent = enhanced_metrics.get("system_memory_percent", 0)
        if mem_percent > 85:
            print(f"⚠️ HIGH MEMORY: {mem_percent}% in {operation}")

    def start_operation(
        self, job_group: str, operation: str, context: Dict[str, Any] = None
    ):
        """Start timing an operation"""
        start_time = time.time()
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
        if operation not in self.operation_start_times:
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

    def log_gc_metrics(self, context: str = "general"):
        """Simple GC monitoring"""
        try:
            start_time = time.time()
            collected = gc.collect()
            gc_time = time.time() - start_time

            gc_stats = {
                "context": context,
                "gc_time_seconds": round(gc_time, 3),
                "objects_collected": collected,
            }

            if gc_time > 0.5:
                gc_stats["gc_pressure"] = "high"
                print(f"⚠️ HIGH GC PRESSURE in {context}: {gc_time:.3f}s")

            self.log("gc_metrics", "info", gc_stats)
            return gc_stats

        except:
            return {}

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
            # Yield a simple dict that can be updated
            yield result_metrics
        except Exception as e:
            result_metrics["error"] = str(e)
            result_metrics["failed"] = True
            raise
        finally:
            self.end_operation(operation_name, result_metrics)
