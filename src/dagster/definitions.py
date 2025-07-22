# src/dagster/definitions.py
from dagster import Definitions
from .legal.definitions import legal_jobs, legal_assets, legal_schedules
from .energy.definitions import energy_jobs, energy_assets, energy_schedules

# Combine all assets, jobs, and schedules
all_assets = legal_assets + energy_assets
all_jobs = legal_jobs + energy_jobs
all_schedules = legal_schedules + energy_schedules

defs = Definitions(
    assets=all_assets,
    jobs=all_jobs,
    schedules=all_schedules,
)
