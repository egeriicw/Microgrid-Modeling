"""Hourly energy of single ResStock and ComStock models (S1-8): reduction, download command and reader.

May import datasets, ontology and mapping (see tests/test_architecture.py).
"""

from microgrid.profiles.clock import TIME_CONVENTION, hour_starts
from microgrid.profiles.errors import ClockError, ProfileError
from microgrid.profiles.reader import (
    HourlyProfile,
    HourlyProfiles,
    HourlyTotal,
    LeftOut,
    ProfileProvenance,
    load_profile,
    load_profiles,
    load_weighted_total,
)

__all__ = [
    "TIME_CONVENTION",
    "ClockError",
    "HourlyProfile",
    "HourlyProfiles",
    "HourlyTotal",
    "LeftOut",
    "ProfileError",
    "ProfileProvenance",
    "hour_starts",
    "load_profile",
    "load_profiles",
    "load_weighted_total",
]
