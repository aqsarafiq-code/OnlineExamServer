"""Configurable load generator package for simulating 100-2000 online exam students."""

from loadgen.profiles import ClientProfile, assign_profile
from loadgen.simulator import LoadConfig, LoadResult, run_load_test

__all__ = ["ClientProfile", "LoadConfig", "LoadResult", "assign_profile", "run_load_test"]
