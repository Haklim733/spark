#!/usr/bin/env python3
"""
Test script to verify Dagster setup and gRPC connectivity
"""

import sys
import os
import time
import subprocess
from pathlib import Path

# Add the project root to Python path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))


def test_dagster_definitions():
    """Test that Dagster definitions can be loaded"""
    try:
        from src.dagster.definitions import defs

        print("✅ Dagster definitions loaded successfully")
        assets_list = list(defs.assets) if defs.assets else []
        print(f"   Assets found: {len(assets_list)}")
        return True
    except Exception as e:
        print(f"❌ Failed to load Dagster definitions: {e}")
        return False


def test_grpc_connectivity():
    """Test gRPC connectivity to dagster_user_code service"""
    try:
        import grpc
        from dagster._grpc.client import DagsterGrpcClient

        # Try to connect to the gRPC server
        client = DagsterGrpcClient(host="localhost", port=4000)

        # Test the connection
        response = client.ping(echo="test")
        print("✅ gRPC connection successful")
        return True
    except Exception as e:
        print(f"❌ gRPC connection failed: {e}")
        return False


def test_docker_services():
    """Check if Docker services are running"""
    try:
        result = subprocess.run(
            ["docker", "compose", "ps"],
            capture_output=True,
            text=True,
            cwd=project_root,
        )

        if result.returncode == 0:
            print("✅ Docker Compose services status:")
            print(result.stdout)
            return True
        else:
            print(f"❌ Docker Compose check failed: {result.stderr}")
            return False
    except Exception as e:
        print(f"❌ Docker command failed: {e}")
        return False


def main():
    """Run all tests"""
    print("🔍 Testing Dagster Setup...")
    print("=" * 50)

    # Test 1: Docker services
    docker_ok = test_docker_services()

    # Test 2: Dagster definitions
    definitions_ok = test_dagster_definitions()

    # Test 3: gRPC connectivity (only if Docker is running)
    grpc_ok = False
    if docker_ok:
        print("\n⏳ Waiting for gRPC server to be ready...")
        time.sleep(5)  # Give the service time to start
        grpc_ok = test_grpc_connectivity()

    print("\n" + "=" * 50)
    print("📊 Test Results:")
    print(f"   Docker Services: {'✅' if docker_ok else '❌'}")
    print(f"   Dagster Definitions: {'✅' if definitions_ok else '❌'}")
    print(f"   gRPC Connectivity: {'✅' if grpc_ok else '❌'}")

    if all([docker_ok, definitions_ok, grpc_ok]):
        print("\n🎉 All tests passed! Dagster should be working correctly.")
    else:
        print("\n⚠️  Some tests failed. Check the output above for details.")
        print("\n💡 Troubleshooting tips:")
        print(
            "   1. Make sure Docker Compose services are running: docker compose up -d"
        )
        print("   2. Check service logs: docker compose logs dagster_user_code")
        print("   3. Verify the workspace.yaml configuration")
        print("   4. Ensure all Python dependencies are installed")


if __name__ == "__main__":
    main()
