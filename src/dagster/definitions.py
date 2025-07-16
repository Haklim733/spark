"""
Dagster Definitions for Legal Documents Ingestion Pipeline
"""

from dagster import Definitions
from src.dagster.legal.assets import legal_ingestion_assets
from src.dagster.energy.assets import energy_ingestion_assets


# Define the Dagster project
defs = Definitions(assets=[*legal_ingestion_assets, *energy_ingestion_assets])
