"""
Final Project IPSD: UTC Boundary Integrity & Time-Chunking Tests
File: tests/test_utc_boundaries.py
Role Attribution: Role 1 (L200240029 - Arifa Satya Wicaksana) & Role 4 (QA)

Menjalankan pengujian otomatis untuk:
1. Validasi slicing sub-window 24 jam tanpa celah milidetik
2. Validasi parsing & formatting ISO-8601 UTC
3. Validasi normalisasi tipe Python pada payload GeoJSON ekstrem/null
"""

from datetime import datetime, timezone
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.ingestion_usgs import (
    build_time_chunks,
    flatten_usgs_feature,
    format_iso_utc,
    ms_to_utc_datetime,
    parse_iso_utc,
)


def test_daily_chunk_continuity():
    start_dt = parse_iso_utc("2026-12-01T00:00:00Z")
    end_dt = parse_iso_utc("2026-12-12T23:59:59Z")
    chunks = build_time_chunks(start_dt, end_dt, chunk_hours=24)

    assert len(chunks) == 12, f"Expected 12 daily chunks, got {len(chunks)}"
    assert chunks[0][0] == start_dt
    assert chunks[-1][1] == end_dt

    # Pastikan tidak ada celah waktu (gap) antara akhir chunk i dan awal chunk i+1
    for i in range(len(chunks) - 1):
        assert chunks[i][1] == chunks[i + 1][0], f"Gap detected between chunk {i} and {i + 1}"
    print("[PASS] test_daily_chunk_continuity: 12 chunks contiguous with 0ms gap.")


def test_iso_utc_roundtrip():
    ts = "2026-12-01T00:00:00Z"
    dt = parse_iso_utc(ts)
    assert dt.tzinfo == timezone.utc
    assert format_iso_utc(dt) == ts
    print("[PASS] test_iso_utc_roundtrip: ISO-8601 UTC preserved.")


def test_flatten_handles_nulls_and_types():
    sample_event = {
        "id": "us7000test",
        "properties": {
            "mag": -0.4,
            "place": None,
            "time": 1796083266380,
            "updated": None,
            "magType": "ml",
            "alert": None,
            "tsunami": 0,
            "sig": 12,
            "type": "earthquake",
        },
        "geometry": {"coordinates": [-149.9, 61.2, -1.5]},
    }
    flat = flatten_usgs_feature(sample_event)
    assert flat["id"] == "us7000test"
    assert isinstance(flat["magnitude"], float) and flat["magnitude"] == -0.4
    assert isinstance(flat["depth_km"], float) and flat["depth_km"] == -1.5
    assert flat["place"] is None
    assert flat["event_time"].tzinfo == timezone.utc
    assert ms_to_utc_datetime(None) is None
    print("[PASS] test_flatten_handles_nulls_and_types: Python normalization OK.")


if __name__ == "__main__":
    test_daily_chunk_continuity()
    test_iso_utc_roundtrip()
    test_flatten_handles_nulls_and_types()
    print("ALL UTC BOUNDARY & INGESTION UNIT TESTS PASSED!")
