import pytest
from pandas import Timestamp

from dscent.time_sequence import get_sequence_before, get_sequence_after


@pytest.fixture
def ts_sequence():
    return [
        Timestamp("2024-01-01"),
        Timestamp("2024-01-05"),
        Timestamp("2024-01-10"),
        Timestamp("2024-01-15"),
        Timestamp("2024-01-20"),
    ]


def test_before_inclusive(ts_sequence):
    result = get_sequence_before(ts_sequence, Timestamp("2024-01-10"))
    assert result == [
        Timestamp("2024-01-01"),
        Timestamp("2024-01-05"),
    ]


def test_before_exclusive(ts_sequence):
    result = get_sequence_before(ts_sequence, Timestamp("2024-01-10"), include_limit=True)
    assert result == [
        Timestamp("2024-01-01"),
        Timestamp("2024-01-05"),
        Timestamp("2024-01-10"),
    ]


def test_after_inclusive(ts_sequence):
    result = get_sequence_after(ts_sequence, Timestamp("2024-01-10"))
    assert result == [
        Timestamp("2024-01-15"),
        Timestamp("2024-01-20"),
    ]


def test_after_exclusive(ts_sequence):
    result = get_sequence_after(ts_sequence, Timestamp("2024-01-10"), include_limit=True)
    assert result == [
        Timestamp("2024-01-10"),
        Timestamp("2024-01-15"),
        Timestamp("2024-01-20"),
    ]


def test_before_out_of_range(ts_sequence):
    result = get_sequence_before(ts_sequence, Timestamp("2023-12-01"))
    assert result == []


def test_after_out_of_range(ts_sequence):
    result = get_sequence_after(ts_sequence, Timestamp("2025-01-01"))
    assert result == []