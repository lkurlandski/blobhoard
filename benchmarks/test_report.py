"""
Tests of the derived numbers in the report.
"""

import math

import report


def _result(seconds: list[float]) -> report.Line:
    return {"payload_bytes": 1000 * report.MiB, "progress_seconds": seconds}


def test_steady_rate_ignores_start_and_end() -> None:
    # 5 s of start-up, then 5% of the payload per second, then a burst of data read ahead.
    seconds = [5.0 + i for i in range(1, 16)] + [20.1, 20.1, 20.1, 20.1, 20.1]
    assert math.isclose(report._steady_rate(_result(seconds)), 50)


def test_steady_rate_needs_a_long_window() -> None:
    assert math.isnan(report._steady_rate(_result([i / 10 for i in range(1, 21)])))
    assert math.isnan(report._steady_rate({"payload_bytes": 1}))
