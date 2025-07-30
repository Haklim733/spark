#!/usr/bin/env python3
"""
Checkpoint Manifest System for Persistent Partition Mappings

Provides true checkpoint-based partitioning with manifest files that persist
partition mappings to enable incremental processing and resumability.
"""
import json
import hashlib
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional, Any, Tuple
from dataclasses import dataclass, asdict
from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, lit, sum as spark_sum

from src.utils.logger import Logger


@dataclass
class PartitionInfo:
    """Information about a single partition"""

    partition_id: str
    files: List[str]
    total_size_mb: float
    estimated_memory_mb: float
    file_count: int
    checksum: str
    created_at: str
    last_processed_at: Optional[str] = None
    processing_status: str = "pending"  # pending, processing, completed, failed


@dataclass
class CheckpointManifest:
    """Complete checkpoint manifest structure"""

    partition_seed: str
    created_at: str
    last_updated_at: str
    namespace: str
    table_name: str
    batch_id: str
    total_files: int
    total_size_mb: float
    partitions: Dict[str, PartitionInfo]
    manifest_version: str = "1.0"

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for JSON serialization"""
        result = asdict(self)
        # Convert PartitionInfo objects to dicts
        result["partitions"] = {
            pid: asdict(pinfo) for pid, pinfo in self.partitions.items()
        }
        return result

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "CheckpointManifest":
        """Create from dictionary (JSON deserialization)"""
        # Convert partition dicts back to PartitionInfo objects
        partitions = {
            pid: PartitionInfo(**pinfo) for pid, pinfo in data["partitions"].items()
        }
        data_copy = data.copy()
        data_copy["partitions"] = partitions
        return cls(**data_copy)


class CheckpointManifestManager:
    """
    Manages checkpoint manifests for persistent partition mappings

    Provides functionality to:
    - Create and persist partition manifests
    - Load existing manifests
    - Compare manifests for incremental processing
    - Update manifest status after processing
    """

    def __init__(
        self,
        spark: SparkSession,
        base_checkpoint_path: str = "s3a://temp/checkpoints",
        logger: Optional[Logger] = None,
    ):
        self.spark = spark
        self.base_checkpoint_path = base_checkpoint_path.rstrip("/")
        self.logger = logger

    def _get_manifest_path(self, namespace: str, table_name: str, batch_id: str) -> str:
        """Get the path for a manifest directory (Spark writes directories, not single files)"""
        return f"{self.base_checkpoint_path}/{namespace}/{table_name}/{batch_id}/partition_manifest"

    def _calculate_files_checksum(self, files: List[str]) -> str:
        """Calculate checksum for a list of files"""
        # Sort files for consistent checksums
        sorted_files = sorted(files)
        content = "|".join(sorted_files)
        return hashlib.sha256(content.encode()).hexdigest()[:16]  # First 16 chars

    def _file_exists(self, path: str) -> bool:
        """Check if a file exists in the filesystem"""
        try:
            # Try to read the file to check existence - handle Spark directory structure
            df = self.spark.read.text(path)
            row_count = df.count()  # Trigger action to verify file exists
            return row_count > 0  # File exists and has content
        except Exception:
            return False

    def _read_json_file(self, path: str) -> Dict[str, Any]:
        """Read JSON file from distributed filesystem"""
        try:
            # Read as text and parse JSON - handle Spark text output format
            df = self.spark.read.text(path)
            rows = df.collect()
            
            if not rows:
                raise Exception("Empty manifest file")
            
            # Combine all rows in case JSON was split across lines
            json_content = "\n".join(row[0] for row in rows if row[0] is not None)
            
            if not json_content.strip():
                raise Exception("Manifest file contains no valid content")
            
            return json.loads(json_content)
        except json.JSONDecodeError as e:
            raise Exception(f"Invalid JSON in manifest: {str(e)}")
        except Exception as e:
            raise Exception(f"Failed to read manifest from {path}: {str(e)}")

    def _write_json_file(self, path: str, data: Dict[str, Any]) -> None:
        """Write JSON file to distributed filesystem"""
        try:
            # Convert to JSON string
            json_content = json.dumps(data, indent=2, sort_keys=True, default=str)

            # Create DataFrame with single row containing JSON
            df = self.spark.createDataFrame([(json_content,)], ["json_content"])

            # Write as single text file (Spark will create directory structure)
            df.coalesce(1).write.mode("overwrite").option("header", "false").text(path)

            if self.logger:
                self.logger.log(
                    "checkpoint_manifest_written",
                    "info",
                    {"manifest_path": path, "size_bytes": len(json_content)},
                )
        except Exception as e:
            raise Exception(f"Failed to write manifest to {path}: {str(e)}")

    def create_manifest(
        self,
        files_with_sizes_df: DataFrame,
        namespace: str,
        table_name: str,
        batch_id: str,
        partition_seed: str,
        max_partition_memory_mb: int = 750,
        processing_overhead_factor: float = 3.0,
        target_partition_count: Optional[int] = None,
    ) -> CheckpointManifest:
        """
        Create a new checkpoint manifest with deterministic partitioning

        Args:
            files_with_sizes_df: DataFrame with file paths and sizes
            namespace: Database namespace
            table_name: Table name
            batch_id: Batch identifier
            partition_seed: Seed for deterministic partitioning
            max_partition_memory_mb: Maximum memory per partition
            processing_overhead_factor: Memory overhead multiplier
            target_partition_count: Target number of partitions

        Returns:
            CheckpointManifest object
        """
        if self.logger:
            self.logger.log(
                "checkpoint_manifest_creation_started",
                "info",
                {
                    "namespace": namespace,
                    "table_name": table_name,
                    "batch_id": batch_id,
                    "partition_seed": partition_seed,
                },
            )

        # Collect file info for deterministic processing
        files_info = files_with_sizes_df.collect()

        if not files_info:
            raise Exception("No files found for manifest creation")

        # Sort files by size descending (largest first) for optimal bin-packing, then by path for determinism
        files_info = sorted(files_info, key=lambda x: (-x.size_mb, x.path))

        # Calculate total memory requirements
        total_size_mb = sum(row.size_mb for row in files_info)
        total_estimated_memory = total_size_mb * processing_overhead_factor

        # Use memory-aware bin-packing algorithm (like create_partitions but improved)
        partitions = {}
        current_partition_index = 0
        current_partition_id = f"checkpoint_{current_partition_index:03d}"
        current_partition_memory = 0.0

        # Initialize first partition
        partitions[current_partition_id] = {
            "files": [],
            "total_size_mb": 0.0,
            "estimated_memory_mb": 0.0,
        }

        for file_info in files_info:
            file_size_mb = file_info.size_mb or 0.1  # Minimum 0.1MB for empty files
            estimated_memory_mb = file_size_mb * processing_overhead_factor

            # Check if this file would exceed partition memory limit
            if (
                current_partition_memory + estimated_memory_mb > max_partition_memory_mb
                and partitions[current_partition_id]["files"]  # Don't create empty partitions
            ):
                # Start new partition
                current_partition_index += 1
                current_partition_id = f"checkpoint_{current_partition_index:03d}"
                partitions[current_partition_id] = {
                    "files": [file_info.path],
                    "total_size_mb": file_size_mb,
                    "estimated_memory_mb": estimated_memory_mb,
                }
                current_partition_memory = estimated_memory_mb
            else:
                # Add to current partition
                partitions[current_partition_id]["files"].append(file_info.path)
                partitions[current_partition_id]["total_size_mb"] += file_size_mb
                partitions[current_partition_id]["estimated_memory_mb"] += estimated_memory_mb
                current_partition_memory += estimated_memory_mb

        # Create PartitionInfo objects
        current_time = datetime.now(timezone.utc).isoformat()
        partition_infos = {}

        for partition_id, partition_data in partitions.items():
            if partition_data["files"]:  # Only include partitions with files
                checksum = self._calculate_files_checksum(partition_data["files"])

                partition_infos[partition_id] = PartitionInfo(
                    partition_id=partition_id,
                    files=partition_data["files"],
                    total_size_mb=partition_data["total_size_mb"],
                    estimated_memory_mb=partition_data["estimated_memory_mb"],
                    file_count=len(partition_data["files"]),
                    checksum=checksum,
                    created_at=current_time,
                    processing_status="pending",
                )

        # Create manifest
        manifest = CheckpointManifest(
            partition_seed=partition_seed,
            created_at=current_time,
            last_updated_at=current_time,
            namespace=namespace,
            table_name=table_name,
            batch_id=batch_id,
            total_files=len(files_info),
            total_size_mb=total_size_mb,
            partitions=partition_infos,
        )

        if self.logger:
            partition_memory_sizes = [p.estimated_memory_mb for p in partition_infos.values()]
            self.logger.log(
                "checkpoint_manifest_created",
                "info",
                {
                    "strategy": "memory_aware_bin_packing",
                    "total_partitions": len(partition_infos),
                    "total_files": len(files_info),
                    "total_size_mb": total_size_mb,
                    "max_partition_memory_mb": max_partition_memory_mb,
                    "avg_memory_per_partition_mb": (
                        sum(partition_memory_sizes) / len(partition_memory_sizes)
                        if partition_memory_sizes
                        else 0
                    ),
                    "max_memory_per_partition_mb": max(partition_memory_sizes) if partition_memory_sizes else 0,
                    "min_memory_per_partition_mb": min(partition_memory_sizes) if partition_memory_sizes else 0,
                    "memory_efficiency": (
                        sum(partition_memory_sizes) / (len(partition_memory_sizes) * max_partition_memory_mb)
                        if partition_memory_sizes and max_partition_memory_mb > 0
                        else 0
                    ),
                },
            )

        return manifest

    def save_manifest(self, manifest: CheckpointManifest) -> str:
        """
        Save manifest to persistent storage

        Args:
            manifest: CheckpointManifest to save

        Returns:
            Path where manifest was saved
        """
        manifest_path = self._get_manifest_path(
            manifest.namespace, manifest.table_name, manifest.batch_id
        )

        # Update last_updated_at
        manifest.last_updated_at = datetime.now(timezone.utc).isoformat()

        # Write to storage
        self._write_json_file(manifest_path, manifest.to_dict())

        if self.logger:
            self.logger.log(
                "checkpoint_manifest_saved",
                "info",
                {
                    "manifest_path": manifest_path,
                    "partitions_count": len(manifest.partitions),
                    "total_files": manifest.total_files,
                },
            )

        return manifest_path

    def load_manifest(
        self, namespace: str, table_name: str, batch_id: str
    ) -> Optional[CheckpointManifest]:
        """
        Load existing manifest from persistent storage

        Args:
            namespace: Database namespace
            table_name: Table name
            batch_id: Batch identifier

        Returns:
            CheckpointManifest if exists, None otherwise
        """
        manifest_path = self._get_manifest_path(namespace, table_name, batch_id)

        if not self._file_exists(manifest_path):
            if self.logger:
                self.logger.log(
                    "checkpoint_manifest_not_found",
                    "info",
                    {"manifest_path": manifest_path},
                )
            return None

        try:
            data = self._read_json_file(manifest_path)
            manifest = CheckpointManifest.from_dict(data)

            if self.logger:
                self.logger.log(
                    "checkpoint_manifest_loaded",
                    "info",
                    {
                        "manifest_path": manifest_path,
                        "partitions_count": len(manifest.partitions),
                        "created_at": manifest.created_at,
                    },
                )

            return manifest
        except Exception as e:
            if self.logger:
                self.logger.log(
                    "checkpoint_manifest_load_failed",
                    "error",
                    {"manifest_path": manifest_path, "error": str(e)},
                )
            
            # Try to clean up corrupted manifest and return None to trigger recreation
            try:
                if self.logger:
                    self.logger.log(
                        "checkpoint_manifest_cleanup_corrupted",
                        "warning",
                        {"manifest_path": manifest_path, "action": "removing_corrupted_manifest"},
                    )
                # Remove corrupted manifest by writing empty content (Spark compatible way)
                empty_df = self.spark.createDataFrame([("",)], ["empty"])
                empty_df.write.mode("overwrite").text(manifest_path + "_corrupted_backup")
            except Exception:
                pass  # Ignore cleanup errors
            
            # Return None to trigger manifest recreation instead of failing
            return None

    def update_partition_status(
        self, manifest: CheckpointManifest, partition_id: str, status: str
    ) -> None:
        """
        Update the processing status of a partition

        Args:
            manifest: CheckpointManifest to update
            partition_id: Partition to update
            status: New status (pending, processing, completed, failed)
        """
        if partition_id in manifest.partitions:
            manifest.partitions[partition_id].processing_status = status
            manifest.partitions[partition_id].last_processed_at = datetime.now(
                timezone.utc
            ).isoformat()

            if self.logger:
                self.logger.log(
                    "checkpoint_partition_status_updated",
                    "info",
                    {
                        "partition_id": partition_id,
                        "status": status,
                        "files_count": manifest.partitions[partition_id].file_count,
                    },
                )

    def get_pending_partitions(self, manifest: CheckpointManifest) -> List[str]:
        """Get list of partition IDs that are pending processing"""
        return [
            pid
            for pid, pinfo in manifest.partitions.items()
            if pinfo.processing_status == "pending"
        ]

    def get_completed_partitions(self, manifest: CheckpointManifest) -> List[str]:
        """Get list of partition IDs that are completed"""
        return [
            pid
            for pid, pinfo in manifest.partitions.items()
            if pinfo.processing_status == "completed"
        ]

    def compare_manifests(
        self, old_manifest: CheckpointManifest, new_manifest: CheckpointManifest
    ) -> Dict[str, List[str]]:
        """
        Compare two manifests to identify changes

        Returns:
            Dict with 'new', 'changed', 'unchanged', 'removed' partition lists
        """
        old_partitions = set(old_manifest.partitions.keys())
        new_partitions = set(new_manifest.partitions.keys())

        new = list(new_partitions - old_partitions)
        removed = list(old_partitions - new_partitions)
        common = list(old_partitions & new_partitions)

        changed = []
        unchanged = []

        for partition_id in common:
            old_checksum = old_manifest.partitions[partition_id].checksum
            new_checksum = new_manifest.partitions[partition_id].checksum

            if old_checksum == new_checksum:
                unchanged.append(partition_id)
            else:
                changed.append(partition_id)

        return {
            "new": new,
            "changed": changed,
            "unchanged": unchanged,
            "removed": removed,
        }
