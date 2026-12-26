"""
Final Project IPSD: Time-Windowed Cloud Data Platform (USGS Earthquakes)
File: src/ingestion_usgs.py
Role Attribution: Role 1 — Ingestion & Time-Window Engineer (L200240029 - Arifa Satya Wicaksana)

Modul ekstraksi berbasis time window UTC eksplisit (ISO-8601) dengan:
- Pre-flight count check (/fdsnws/event/1/count)
- Daily sub-window slicing (24 jam) tanpa celah milidetik
- Offset pagination (limit=5000) untuk volume tinggi
- Resilient HTTP retry & exponential backoff (429 / 5xx / timeout)
- JSON flattening & normalisasi tipe Python ketat
"""

from datetime import datetime, timedelta, timezone
import time
import requests

USGS_QUERY_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
USGS_COUNT_URL = "https://earthquake.usgs.gov/fdsnws/event/1/count"

DEFAULT_WINDOW_START_UTC = "2026-12-01T00:00:00Z"
DEFAULT_WINDOW_END_UTC = "2026-12-12T23:59:59Z"
DEFAULT_CHUNK_HOURS = 24
DEFAULT_PAGE_LIMIT = 5000
DEFAULT_MAX_RETRIES = 4
DEFAULT_REQUEST_TIMEOUT = 30


def parse_iso_utc(ts_str: str) -> datetime:
    """Parse string ISO-8601 UTC (e.g. '2026-12-01T00:00:00Z') ke datetime timezone-aware UTC."""
    return datetime.fromisoformat(ts_str.replace("Z", "+00:00")).astimezone(timezone.utc)


def format_iso_utc(dt: datetime) -> str:
    """Format datetime UTC ke string ISO-8601 untuk query parameter USGS API."""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_time_chunks(start_dt: datetime, end_dt: datetime, chunk_hours: int = DEFAULT_CHUNK_HOURS):
    """Memecah rentang waktu [start_dt, end_dt] menjadi sub-window berurutan tanpa celah milidetik."""
    if end_dt <= start_dt:
        raise ValueError("end_dt harus lebih besar daripada start_dt.")
    chunks = []
    cursor = start_dt
    step = timedelta(hours=chunk_hours)
    while cursor < end_dt:
        nxt = min(cursor + step, end_dt)
        chunks.append((cursor, nxt))
        cursor = nxt
    return chunks


def http_get_with_retry(
    session: requests.Session,
    url: str,
    params: dict,
    max_retries: int = DEFAULT_MAX_RETRIES,
    timeout: int = DEFAULT_REQUEST_TIMEOUT,
) -> requests.Response:
    """HTTP GET dengan penanganan timeout, rate limit (429), dan transient 5xx via exponential backoff."""
    for attempt in range(1, max_retries + 1):
        try:
            resp = session.get(url, params=params, timeout=timeout)
            if resp.status_code == 429 or resp.status_code >= 500:
                retry_after = resp.headers.get("Retry-After")
                wait_sec = float(retry_after) if retry_after else float(2 ** attempt)
                print(
                    f"  [WARN] HTTP {resp.status_code} on attempt {attempt}/{max_retries}. "
                    f"Retrying in {wait_sec:.1f}s..."
                )
                time.sleep(wait_sec)
                continue
            resp.raise_for_status()
            return resp
        except requests.exceptions.RequestException as exc:
            if attempt == max_retries:
                raise RuntimeError(f"USGS API gagal setelah {max_retries} percobaan: {exc}") from exc
            wait_sec = float(2 ** attempt)
            print(
                f"  [WARN] Request error ({exc}) on attempt {attempt}/{max_retries}. "
                f"Retrying in {wait_sec:.1f}s..."
            )
            time.sleep(wait_sec)
    raise RuntimeError("Exceeded maximum retries for USGS API.")


def to_float(val):
    try:
        return float(val) if val is not None else None
    except (TypeError, ValueError):
        return None


def to_int(val):
    try:
        return int(val) if val is not None else None
    except (TypeError, ValueError):
        return None


def ms_to_utc_datetime(ms_val):
    """Konversi Unix epoch milidetik ke datetime timezone-aware UTC."""
    if ms_val is None:
        return None
    try:
        return datetime.fromtimestamp(float(ms_val) / 1000.0, tz=timezone.utc)
    except (TypeError, ValueError, OSError):
        return None


def flatten_usgs_feature(event: dict) -> dict:
    """Flatten satu fitur GeoJSON USGS menjadi flat dictionary dengan tipe Python ternormalisasi."""
    props = event.get("properties") or {}
    geom = event.get("geometry") or {}
    coords = geom.get("coordinates") or [None, None, None]

    return {
        "id": str(event.get("id")) if event.get("id") is not None else None,
        "magnitude": to_float(props.get("mag")),
        "place": str(props.get("place")) if props.get("place") is not None else None,
        "event_time": ms_to_utc_datetime(props.get("time")),
        "updated_time": ms_to_utc_datetime(props.get("updated")),
        "longitude": to_float(coords[0]) if len(coords) > 0 else None,
        "latitude": to_float(coords[1]) if len(coords) > 1 else None,
        "depth_km": to_float(coords[2]) if len(coords) > 2 else None,
        "magnitude_type": str(props.get("magType")) if props.get("magType") is not None else None,
        "alert": str(props.get("alert")) if props.get("alert") is not None else None,
        "tsunami": to_int(props.get("tsunami")),
        "significance": to_int(props.get("sig")),
        "event_type": str(props.get("type")) if props.get("type") is not None else None,
        "status": str(props.get("status")) if props.get("status") is not None else None,
        "felt": to_int(props.get("felt")),
        "cdi": to_float(props.get("cdi")),
        "mmi": to_float(props.get("mmi")),
        "rms": to_float(props.get("rms")),
        "url": str(props.get("url")) if props.get("url") is not None else None,
    }


def extract_usgs_window(
    window_start_iso: str = DEFAULT_WINDOW_START_UTC,
    window_end_iso: str = DEFAULT_WINDOW_END_UTC,
    chunk_hours: int = DEFAULT_CHUNK_HOURS,
    page_limit: int = DEFAULT_PAGE_LIMIT,
):
    """Ekstraksi seluruh event USGS pada rentang UTC [window_start_iso, window_end_iso]."""
    start_dt = parse_iso_utc(window_start_iso)
    end_dt = parse_iso_utc(window_end_iso)

    session = requests.Session()
    session.headers.update({"User-Agent": "IPSD-Capstone-DataPlatform/1.0"})

    count_resp = http_get_with_retry(
        session,
        USGS_COUNT_URL,
        params={"starttime": format_iso_utc(start_dt), "endtime": format_iso_utc(end_dt)},
    )
    expected_total = int(count_resp.text.strip())
    print(f"[PRE-FLIGHT] Window UTC: {window_start_iso} -> {window_end_iso} | Expected: {expected_total}")

    chunks = build_time_chunks(start_dt, end_dt, chunk_hours=chunk_hours)
    raw_records = []

    for idx, (c_start, c_end) in enumerate(chunks, start=1):
        offset = 1
        chunk_fetched = 0
        while True:
            params = {
                "format": "geojson",
                "starttime": format_iso_utc(c_start),
                "endtime": format_iso_utc(c_end),
                "limit": page_limit,
                "offset": offset,
                "orderby": "time-asc",
            }
            resp = http_get_with_retry(session, USGS_QUERY_URL, params=params)
            features = (resp.json().get("features")) or []
            for event in features:
                raw_records.append(flatten_usgs_feature(event))
            batch_len = len(features)
            chunk_fetched += batch_len
            if batch_len < page_limit:
                break
            offset += page_limit

        print(
            f"  Chunk {idx:02d}/{len(chunks):02d} "
            f"[{format_iso_utc(c_start)} -> {format_iso_utc(c_end)}]: {chunk_fetched} events"
        )

    print(f"[INGESTION DONE] Total raw records: {len(raw_records)} (expected: {expected_total})")
    return raw_records, expected_total


if __name__ == "__main__":
    recs, expected = extract_usgs_window()
    print(f"Fetched {len(recs)} / {expected} records.")
