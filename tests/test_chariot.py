"""Tests for the Chariot connector's pure helpers (no network)."""

from ccef_connections.connectors.chariot import dollars, effective_date


def test_dollars_from_cents():
    assert dollars(18000) == 180.0
    assert dollars(None) == 0.0


def test_effective_date_field_wins_for_workplace_giving():
    d = {"platform": {"name": "Benevity"}, "effective_date": "2026-08-18T00:00:00Z",
         "created_at": "2026-08-31T12:31:35Z"}
    got = effective_date(d)
    assert got["date"] == "2026-08-18"
    assert got["certain"] is True
    assert got["platform"] == "Benevity"


def test_effective_date_field_wins_for_daf():
    d = {"platform": {"name": "Fidelity Charitable"}, "effective_date": "2026-12-17T00:00:00Z",
         "created_at": "2026-12-16T12:22:21.7Z"}
    assert effective_date(d)["date"] == "2026-12-17"


def test_fallback_without_field_delayed_platform_is_uncertain():
    d = {"platform": {"name": "Benevity"}, "created_at": "2026-08-31T12:31:35Z"}
    got = effective_date(d)
    assert got["date"] == "2026-08-31"
    assert got["certain"] is False


def test_fallback_without_field_daf_is_certain():
    d = {"platform": {"name": "Daffy"}, "created_at": "2026-09-01T10:00:00Z"}
    got = effective_date(d)
    assert got["date"] == "2026-09-01"
    assert got["certain"] is True
