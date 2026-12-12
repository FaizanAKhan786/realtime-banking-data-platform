"""Synthetic banking data generator package."""

from generators.engine import BankingDataGenerator
from generators.profiles import PROFILES, ScaleProfile, resolve_profile
from generators.stream import build_cdc_envelope, generate_stream_event, run_stream

__all__ = [
    "BankingDataGenerator",
    "PROFILES",
    "ScaleProfile",
    "build_cdc_envelope",
    "generate_stream_event",
    "resolve_profile",
    "run_stream",
]
