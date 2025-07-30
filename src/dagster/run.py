#!/usr/bin/env python3
"""
Dagster Pipeline CLI Runner
Provides command-line interface for materializing different data pipelines
"""
import argparse
import sys
from typing import Dict, Any

from dagster import DagsterInstance, materialize
from dagster_graphql import DagsterGraphQLClient

from src.dagster.legal.assets import (
    legal_ingestion_assets,
    legal_docs_content_files,
    legal_docs_content_processed,
    legal_docs_content_validation,
    legal_docs_content_summary,
    legal_docs_metadata_files,
    legal_docs_metadata_processed,
    legal_docs_metadata_validation,
    legal_docs_metadata_summary,
)


class PipelineRunner:
    """CLI runner for Dagster data pipelines"""

    def __init__(self, dagster_url: str = "http://localhost:3000", timeout: int = 60):
        self.dagster_url = dagster_url

        # Initialize GraphQL client
        try:
            # Parse the URL to get hostname and port
            from urllib.parse import urlparse

            parsed = urlparse(dagster_url)
            hostname = parsed.hostname or "localhost"
            port = parsed.port or 3000

            self.client = DagsterGraphQLClient(
                hostname=hostname, port_number=port, timeout=timeout
            )
            self.has_remote_connection = True
            print(f"✅ Connected to Dagster instance at {dagster_url}")
        except Exception as e:
            print(f"⚠️  Could not connect to Dagster instance at {dagster_url}: {e}")
            self.client = None
            self.has_remote_connection = False

        # Keep instance for backward compatibility where needed
        try:
            self.instance = DagsterInstance.get()
        except:
            self.instance = None

    def create_legal_content_config(self, args) -> Dict[str, Any]:
        """Create configuration for legal content pipeline"""
        base_config = {
            "file_path_pattern": args.content_pattern
            or "s3a://raw/docs/legal/**/**/content/*.txt",
            "namespace": args.namespace or "legal",
            "table_name": args.content_table or "docs_content",
            "temp_storage_path": args.temp_storage
            or "s3a://temp/legal/content/processed/",
            "worker_memory_mb": args.worker_memory,
            "memory_safety_factor": args.memory_safety_factor,
            "processing_overhead_factor": args.processing_overhead_factor,
            "mode": "text",
            "app_name_prefix": "dagster_legal_content",
        }

        return {
            "ops": {
                "legal_docs_content_files": {"config": base_config},
                "legal_docs_content_processed": {"config": base_config},
                "legal_docs_content_validation": {"config": base_config},
                "legal_docs_content_summary": {"config": base_config},
            }
        }

    def create_legal_metadata_config(self, args) -> Dict[str, Any]:
        """Create configuration for legal metadata pipeline"""
        base_config = {
            "file_path_pattern": args.metadata_pattern
            or "s3a://raw/docs/legal/**/**/metadata/*.json",
            "namespace": args.namespace or "legal",
            "table_name": args.metadata_table or "docs_metadata",
            "temp_storage_path": args.temp_storage
            or "s3a://temp/legal/metadata/processed/",
            "worker_memory_mb": args.worker_memory,
            "memory_safety_factor": args.memory_safety_factor,
            "processing_overhead_factor": args.processing_overhead_factor,
            "mode": "json",
            "app_name_prefix": "dagster_legal_metadata",
        }

        return {
            "ops": {
                "legal_docs_metadata_files": {"config": base_config},
                "legal_docs_metadata_processed": {"config": base_config},
                "legal_docs_metadata_validation": {"config": base_config},
                "legal_docs_metadata_summary": {"config": base_config},
            }
        }

    def create_energy_config(self, args) -> Dict[str, Any]:
        """Create configuration for energy pipeline"""
        base_config = {
            "file_path_pattern": args.file_pattern
            or "s3a://raw/energy/**/*.parquet",
            "namespace": args.namespace or "energy",
            "table_name": args.table_name or "pv_data",
            "temp_storage_path": args.temp_storage
            or "s3a://temp/energy/processed/",
            "worker_memory_mb": args.worker_memory,
            "memory_safety_factor": args.memory_safety_factor,
            "processing_overhead_factor": args.processing_overhead_factor,
            "mode": "parquet",
            "app_name_prefix": "dagster_energy",
        }

        return {
            "ops": {
                "energy_pv_data_files": {"config": base_config},
                "energy_pv_data_processed": {"config": base_config},
                "energy_pv_data_validation": {"config": base_config},
                "energy_pv_data_summary": {"config": base_config},
            }
        }

    def run_legal_content(self, args):
        """Run legal content pipeline"""
        print("🚀 Running Legal Content Pipeline...")
        config = self.create_legal_content_config(args)

        if args.step == "discovery":
            assets = [legal_docs_content_files]
        elif args.step == "processing":
            assets = [legal_docs_content_files, legal_docs_content_processed]
        elif args.step == "validation":
            assets = [
                legal_docs_content_files,
                legal_docs_content_processed,
                legal_docs_content_validation,
            ]
        else:  # full
            assets = [
                legal_docs_content_files,
                legal_docs_content_processed,
                legal_docs_content_validation,
                legal_docs_content_summary,
            ]

        if args.use_job:
            if self.has_remote_connection:
                try:
                    result = self.client.submit_job_execution(
                        job_name="legal_content_pipeline",
                        repository_location_name="local_ingestion",
                        repository_name="__repository__",
                        run_config=config,
                    )
                    if hasattr(result, "run_id"):
                        print(f"✅ Job submitted with run ID: {result.run_id}")
                    elif isinstance(result, str):
                        print(f"✅ Job submitted with run ID: {result}")
                    else:
                        print(f"✅ Job submitted successfully: {result}")
                except Exception as e:
                    print(f"❌ Failed to submit job: {e}")
                    raise Exception(f"Legal content job submission failed: {e}")
            else:
                print("❌ No remote connection available.")
                raise Exception("No remote connection available for job submission")
        else:
            # For assets, fall back to local materialize if instance available
            if self.instance:
                result = materialize(
                    assets=assets, run_config=config, instance=self.instance
                )
                print(f"✅ Materialized {len(assets)} assets successfully")
            else:
                print(
                    "⚠️  Asset materialization requires local Dagster instance. Use --use-job for remote execution."
                )
                raise Exception("No local Dagster instance available for asset materialization")

    def run_legal_metadata(self, args):
        """Run legal metadata pipeline"""
        print("🚀 Running Legal Metadata Pipeline...")
        config = self.create_legal_metadata_config(args)

        if args.step == "discovery":
            assets = [legal_docs_metadata_files]
        elif args.step == "processing":
            assets = [legal_docs_metadata_files, legal_docs_metadata_processed]
        elif args.step == "validation":
            assets = [
                legal_docs_metadata_files,
                legal_docs_metadata_processed,
                legal_docs_metadata_validation,
            ]
        else:  # full
            assets = [
                legal_docs_metadata_files,
                legal_docs_metadata_processed,
                legal_docs_metadata_validation,
                legal_docs_metadata_summary,
            ]

        if args.use_job:
            if self.has_remote_connection:
                # Submit job using DagsterGraphQLClient
                print("🚀 Submitting job to remote Dagster instance...")
                print(f"📋 Config being sent: {config}")
                try:
                    result = self.client.submit_job_execution(
                        job_name="legal_metadata_pipeline",
                        repository_location_name="local_ingestion",
                        repository_name="__repository__",
                        run_config=config,
                    )
                    # Handle different return types
                    if hasattr(result, "run_id"):
                        print(f"✅ Job submitted with run ID: {result.run_id}")
                    elif isinstance(result, str):
                        print(f"✅ Job submitted with run ID: {result}")
                    else:
                        print(f"✅ Job submitted successfully: {result}")
                except Exception as e:
                    print(f"❌ Failed to submit job: {e}")
                    print(
                        "💡 Check Dagster UI at http://localhost:3000 for more details"
                    )
                    raise Exception(f"Legal metadata job submission failed: {e}")
            else:
                print(
                    "❌ No remote connection available. Check your Dagster cluster URL."
                )
                raise Exception("No remote connection available for job submission")
        else:
            # For assets, fall back to local materialize if instance available
            if self.instance:
                result = materialize(
                    assets=assets, run_config=config, instance=self.instance
                )
                print(f"✅ Materialized {len(assets)} assets successfully")
            else:
                print(
                    "⚠️  Asset materialization requires local Dagster instance. Use --use-job for remote execution."
                )
                raise Exception("No local Dagster instance available for asset materialization")

    def run_legal_full(self, args):
        """Run full legal pipeline (both content and metadata)"""
        print("🚀 Running Full Legal Pipeline...")

        # Create combined configuration
        content_config = self.create_legal_content_config(args)
        metadata_config = self.create_legal_metadata_config(args)

        if args.use_job:
            if self.has_remote_connection:
                try:
                    result = self.client.submit_job_execution(
                        job_name="legal_full_pipeline",
                        repository_location_name="local_ingestion",
                        repository_name="__repository__",
                        run_config=content_config,
                    )
                    if hasattr(result, "run_id"):
                        print(
                            f"✅ Full legal job submitted with run ID: {result.run_id}"
                        )
                    elif isinstance(result, str):
                        print(f"✅ Full legal job submitted with run ID: {result}")
                    else:
                        print(f"✅ Full legal job submitted successfully: {result}")
                except Exception as e:
                    print(f"❌ Failed to submit job: {e}")
                    raise Exception(f"Legal full job submission failed: {e}")
            else:
                print("❌ No remote connection available.")
                raise Exception("No remote connection available for job submission")
        else:
            # For assets, fall back to local materialize if instance available
            if self.instance:
                result = materialize(
                    assets=legal_ingestion_assets,
                    run_config=content_config,
                    instance=self.instance,
                )
                print(f"✅ Materialized all legal assets successfully")
            else:
                print(
                    "⚠️  Asset materialization requires local Dagster instance. Use --use-job for remote execution."
                )
                raise Exception("No local Dagster instance available for asset materialization")

    def run_energy(self, args):
        """Run energy pipeline"""
        print("🚀 Running Energy Pipeline...")
        print("⚠️  Energy pipeline using generic pattern - implementation needed")
        config = self.create_energy_config(args)

        # TODO: Implement energy assets using generic pipeline pattern
        # For now, just show the config that would be used
        print(f"📋 Configuration: {config}")
        print(
            "🔧 To implement: Create energy assets using create_pipeline_assets() with appropriate transformers"
        )

    def list_assets(self, args):
        """List available assets"""
        print("📋 Available Legal Assets:")
        print("  Content Pipeline:")
        print("    - legal_docs_content_files (discovery)")
        print("    - legal_docs_content_processed (processing)")
        print("    - legal_docs_content_validation (validation)")
        print("    - legal_docs_content_summary (summary)")
        print("  Metadata Pipeline:")
        print("    - legal_docs_metadata_files (discovery)")
        print("    - legal_docs_metadata_processed (processing)")
        print("    - legal_docs_metadata_validation (validation)")
        print("    - legal_docs_metadata_summary (summary)")
        print("  Energy Pipeline:")
        print("    - 🔧 To be implemented using generic pattern")


def create_parser():
    """Create command line argument parser"""
    parser = argparse.ArgumentParser(
        description="Dagster Pipeline CLI Runner",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
            Examples:
            # Run legal content pipeline with custom config
            uv run -m run legal-content --worker-memory 1024 --temp-storage s3a://temp/legal/

            # Run only discovery step for metadata
            python run.py legal-metadata --step discovery

            # Run full legal pipeline using job execution
            python run.py legal-full --use-job

            # List all available assets
            python run.py list-assets
                    """,
    )

    # Global arguments
    parser.add_argument(
        "--dagster-url",
        default="http://localhost:3000",
        help="Dagster web server URL (default: http://localhost:3000)",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=60,
        help="Timeout for Dagster operations in seconds (default: 60)",
    )

    subparsers = parser.add_subparsers(dest="command", help="Pipeline commands")

    # Legal content pipeline
    legal_content = subparsers.add_parser(
        "legal-content", help="Run legal content pipeline"
    )
    legal_content.add_argument("--content-pattern", help="Content file pattern")
    legal_content.add_argument(
        "--content-table", default="docs_content", help="Content table name"
    )
    legal_content.add_argument(
        "--namespace", default="legal", help="Database namespace"
    )
    legal_content.add_argument("--temp-storage", help="Temporary storage path")
    legal_content.add_argument(
        "--worker-memory", type=int, default=700, help="Worker memory in MB"
    )
    legal_content.add_argument(
        "--memory-safety-factor", type=float, default=0.6, help="Memory safety factor"
    )
    legal_content.add_argument(
        "--processing-overhead-factor",
        type=float,
        default=3.0,
        help="Processing overhead factor",
    )
    legal_content.add_argument(
        "--step",
        choices=["discovery", "processing", "validation", "full"],
        default="full",
        help="Pipeline step to run",
    )
    legal_content.add_argument(
        "--use-job",
        action="store_true",
        help="Use job execution instead of asset materialization",
    )

    # Legal metadata pipeline
    legal_metadata = subparsers.add_parser(
        "legal-metadata", help="Run legal metadata pipeline"
    )
    legal_metadata.add_argument("--metadata-pattern", help="Metadata file pattern")
    legal_metadata.add_argument(
        "--metadata-table", default="docs_metadata", help="Metadata table name"
    )
    legal_metadata.add_argument(
        "--namespace", default="legal", help="Database namespace"
    )
    legal_metadata.add_argument("--temp-storage", help="Temporary storage path")
    legal_metadata.add_argument(
        "--worker-memory", type=int, default=700, help="Worker memory in MB"
    )
    legal_metadata.add_argument(
        "--memory-safety-factor", type=float, default=0.6, help="Memory safety factor"
    )
    legal_metadata.add_argument(
        "--processing-overhead-factor",
        type=float,
        default=3.0,
        help="Processing overhead factor",
    )
    legal_metadata.add_argument(
        "--step",
        choices=["discovery", "processing", "validation", "full"],
        default="full",
        help="Pipeline step to run",
    )
    legal_metadata.add_argument(
        "--use-job",
        action="store_true",
        help="Use job execution instead of asset materialization",
    )

    # Full legal pipeline
    legal_full = subparsers.add_parser(
        "legal-full", help="Run full legal pipeline (content + metadata)"
    )
    legal_full.add_argument("--content-pattern", help="Content file pattern")
    legal_full.add_argument("--metadata-pattern", help="Metadata file pattern")
    legal_full.add_argument("--namespace", default="legal", help="Database namespace")
    legal_full.add_argument("--temp-storage", help="Temporary storage path")
    legal_full.add_argument(
        "--worker-memory", type=int, default=700, help="Worker memory in MB"
    )
    legal_full.add_argument(
        "--memory-safety-factor", type=float, default=0.6, help="Memory safety factor"
    )
    legal_full.add_argument(
        "--processing-overhead-factor",
        type=float,
        default=3.0,
        help="Processing overhead factor",
    )
    legal_full.add_argument(
        "--use-job",
        action="store_true",
        help="Use job execution instead of asset materialization",
    )

    # Energy pipeline
    energy = subparsers.add_parser("energy", help="Run energy pipeline")
    energy.add_argument("--file-pattern", help="Energy file pattern")
    energy.add_argument("--table-name", help="Target table name")
    energy.add_argument("--namespace", default="energy", help="Database namespace")
    energy.add_argument("--temp-storage", help="Temporary storage path")
    energy.add_argument(
        "--worker-memory", type=int, default=700, help="Worker memory in MB"
    )
    energy.add_argument(
        "--memory-safety-factor", type=float, default=0.6, help="Memory safety factor"
    )
    energy.add_argument(
        "--processing-overhead-factor",
        type=float,
        default=3.0,
        help="Processing overhead factor",
    )
    energy.add_argument(
        "--step",
        choices=["discovery", "processing", "validation", "full"],
        default="full",
        help="Pipeline step to run",
    )

    # List assets
    list_cmd = subparsers.add_parser("list-assets", help="List available assets")

    return parser


def main():
    """Main entry point"""
    parser = create_parser()
    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        sys.exit(1)

    runner = PipelineRunner(dagster_url=args.dagster_url, timeout=args.timeout)

    try:
        if args.command == "legal-content":
            runner.run_legal_content(args)
        elif args.command == "legal-metadata":
            runner.run_legal_metadata(args)
        elif args.command == "legal-full":
            runner.run_legal_full(args)
        elif args.command == "energy":
            runner.run_energy(args)
        elif args.command == "list-assets":
            runner.list_assets(args)
        else:
            print(f"❌ Unknown command: {args.command}")
            sys.exit(1)

        print("🎉 Pipeline execution completed successfully!")

    except Exception as e:
        print(f"❌ Pipeline execution failed: {str(e)}")
        sys.exit(1)


if __name__ == "__main__":
    main()
