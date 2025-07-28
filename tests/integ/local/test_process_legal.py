#!/usr/bin/env python3
"""
Integration tests for PV Data processing pipeline using real MinIO data
"""

import pytest
from src.utils.session import create_spark_session, SparkVersion
from src.utils.ddl import DDLLoader
from src.legal.ingest_docs_content import main as docs_content_main
from src.legal.ingest_docs_metadata import main as docs_metadata_main
from src.utils.logger import generate_job_id
import time

APP_NAME = "test_process_legal_integration"


@pytest.fixture(scope="session")
def spark_session():
    """Create Spark session for testing"""
    spark = create_spark_session(
        app_name=APP_NAME,
        spark_version=SparkVersion.SPARK_CONNECT_3_5,
        catalog="iceberg",
    )
    yield spark
    spark.stop()


@pytest.fixture(scope="session")
def default_spark_session():
    """Create Spark session for testing"""
    spark = create_spark_session(
        app_name=APP_NAME,
        spark_version=SparkVersion.SPARK_CONNECT_3_5,
    )
    yield spark
    spark.stop()


@pytest.fixture(scope="session")
def ddl_loader():
    """Create DDL loader instance"""
    return DDLLoader()


@pytest.fixture(scope="session")
def test_namespace(spark_session):
    """Create test namespace"""
    spark_session.sql("CREATE NAMESPACE IF NOT EXISTS test")
    return "test"


@pytest.fixture(scope="session")
def table_docs_content(spark_session, ddl_loader, test_namespace):
    """Create pv_data table using DDL loader"""
    spark_session.sql("DROP TABLE IF EXISTS test.docs_content")
    ddl_content = ddl_loader.load_ddl("legal/docs_content.sql")
    print(f"Original DDL:\n{ddl_content}")

    ddl = ddl_loader.modify_ddl(
        ddl_content=ddl_content,
        table_name="legal.docs_content",
        new_table_name="test.docs_content",
    )
    ddl_loader.execute_iceberg_ddl(ddl, spark_session)
    spark_session.sql("DESCRIBE test.docs_content")
    return "test.docs_content"


@pytest.fixture(scope="session")
def table_docs_metadata(spark_session, ddl_loader, test_namespace):
    """Create raw metadata table using DDL loader"""
    ddl_content = ddl_loader.load_ddl("legal/docs_metadata.sql")
    print(f"Original DDL:\n{ddl_content}")
    spark_session.sql("DROP TABLE IF EXISTS test.docs_metadata")

    ddl = ddl_loader.modify_ddl(
        ddl_content=ddl_content,
        table_name="legal.docs_metadata",
        new_table_name="test.docs_metadata",
    )
    ddl_loader.execute_iceberg_ddl(ddl, spark_session)
    return "test.docs_metadata"


def test_legal_docs_pipeline(spark_session, test_namespace, table_docs_content):
    """Test site pipeline main function"""

    batch_id = time.strftime("%Y%m%d")
    spark_session.sql(f"DESCRIBE {table_docs_content}").show()
    spark_session.sql(f"SELECT * FROM {table_docs_content}.refs").show()

    docs_content_main(
        namespace="test",
        table_name="docs_content",
        batch_id=batch_id,
        file_path_pattern="s3a://raw/docs/legal/**/**/content/*.txt",
        limit=50,
        spark_session=spark_session,
        app_name=APP_NAME,
    )

    # Verify data was processed
    result_df = spark_session.sql(
        f"SELECT COUNT(*) as count FROM {table_docs_content}.branch_staging_{batch_id}"
    )
    count = result_df.collect()[0]["count"]
    assert count > 0, "Legal pipeline should process some records"

    print(f"✅ Site pipeline processed {count} records")


def test_legal_docs_metadata_pipeline(
    spark_session, test_namespace, table_docs_metadata
):
    """Test site pipeline main function"""
    batch_id = time.strftime("%Y%m%d")
    spark_session.sql(f"DESCRIBE {table_docs_metadata}").show()
    spark_session.sql(f"SELECT * FROM {table_docs_metadata}.refs").show()

    docs_metadata_main(
        namespace="test",
        table_name="docs_metadata",
        batch_id=batch_id,
        file_path_pattern="s3a://raw/docs/legal/**/**/metadata/*.json",
        limit=50,
        spark_session=spark_session,
        app_name=APP_NAME,
    )

    # Verify data was processed
    result_df = spark_session.sql(
        f"SELECT COUNT(*) as count FROM {table_docs_metadata}.branch_staging_{batch_id}"
    )
    count = result_df.collect()[0]["count"]
    assert count > 0, "Legal pipeline should process some records"

    print(f"✅ Site pipeline processed {count} records")
