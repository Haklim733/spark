# src/dagster/definitions.py
from dagster import Definitions
from .legal.definitions import legal_jobs, legal_assets, legal_schedules
from .energy.definitions import energy_jobs, energy_assets, energy_schedules
from .dataops.definitions import dataops_jobs, dataops_assets, dataops_schedules
from .dataops.sensors import log_monitoring_sensor
import os

# Combine all assets, jobs, and schedules
all_assets = legal_assets + energy_assets + dataops_assets
all_jobs = legal_jobs + energy_jobs + dataops_jobs
all_schedules = legal_schedules + energy_schedules + dataops_schedules
all_sensors = [log_monitoring_sensor]

defs = Definitions(
    assets=all_assets,
    jobs=all_jobs,
    schedules=all_schedules,
    sensors=all_sensors,
)
