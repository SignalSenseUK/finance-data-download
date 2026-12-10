"""Tests for utils/clock.py."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from finance_downloader.utils.clock import now_utc, system_clock, to_utc


def test_now_utc_treats_naive_as_utc_and_converts_aware():
    assert now_utc(lambda: datetime(2024, 1, 5, 12, 0)) == datetime(
        2024, 1, 5, 12, 0, tzinfo=timezone.utc
    )
    plus_two = timezone(timedelta(hours=2))
    assert now_utc(lambda: datetime(2024, 1, 5, 14, 0, tzinfo=plus_two)) == datetime(
        2024, 1, 5, 12, 0, tzinfo=timezone.utc
    )


def test_system_clock_is_aware_utc():
    assert system_clock().tzinfo == timezone.utc


def test_to_utc_treats_naive_as_utc_and_converts_aware():
    assert to_utc(datetime(2024, 1, 5, 12, 0)) == datetime(2024, 1, 5, 12, 0, tzinfo=timezone.utc)
    minus_five = timezone(timedelta(hours=-5))
    converted = to_utc(datetime(2024, 1, 5, 7, 0, tzinfo=minus_five))
    assert converted == datetime(2024, 1, 5, 12, 0, tzinfo=timezone.utc)
    assert converted.tzinfo == timezone.utc
