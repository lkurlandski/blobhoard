"""Shared pytest configuration: opt-in markers for slow tests and real-data benchmarks."""

import os

import pytest
from hypothesis import settings

settings.register_profile("ci", max_examples=200, deadline=None)
settings.register_profile("dev", max_examples=50, deadline=None)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "dev"))


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption("--run-slow", action="store_true", help="run tests marked slow")


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    run_slow = bool(config.getoption("--run-slow"))
    real_data = bool(os.environ.get("BLOBHOARD_REAL_DATA"))  # empty counts as unset
    for item in items:
        if "slow" in item.keywords and not run_slow:
            item.add_marker(pytest.mark.skip(reason="needs --run-slow"))
        if "real_data" in item.keywords and not real_data:
            item.add_marker(pytest.mark.skip(reason="set BLOBHOARD_REAL_DATA=<path> to run"))
