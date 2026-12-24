# Dokumentasi Pemetaan Schema: Raw USGS GeoJSON → PySpark `StructType` → Supabase PostgreSQL

**Role Attribution:** Role 1 — Ingestion & Time-Window Engineer (`L200240029` — Arifa Satya Wicaksana)

Dokumen ini mendefinisikan kontrak skema (*schema contract*) dari payload GeoJSON mentah USGS FDSNWS API hingga tipe eksplisit PySpark dan kolom akhir di Supabase PostgreSQL.

## 1. Pemetaan Raw JSON ke PySpark `RAW_SCHEMA`

| Sumber GeoJSON USGS | Nama Kolom | Tipe Python (Normalisasi) | PySpark `StructType` | PostgreSQL (`earthquakes_clean`) | Kebijakan Validasi / Imputasi |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `feature.id` | `id` | `str \| None` | `StringType()` | `TEXT PRIMARY KEY` | Wajib non-null & non-empty (`MISSING_ID`) |
| `properties.mag` | `magnitude` | `float \| None` | `DoubleType()` | `DOUBLE PRECISION NOT NULL` | Wajib `>= 0` (`NULL_OR_NEGATIVE_MAGNITUDE`) |
| `properties.place` | `place` | `str \| None` | `StringType()` | `TEXT NOT NULL` | Impute `"Unknown"` jika kosong |
| `properties.time` (epoch ms) | `event_time` | `datetime (UTC)` | `TimestampType()` | `TIMESTAMPTZ NOT NULL` | Wajib di dalam `[WINDOW_START_UTC, WINDOW_END_UTC]` |
| `properties.updated` (epoch ms) | `updated_time` | `datetime (UTC)` | `TimestampType()` | `TIMESTAMPTZ` | Digunakan untuk tie-break deduplikasi `id` |
| `geometry.coordinates[0]` | `longitude` | `float \| None` | `DoubleType()` | `DOUBLE PRECISION NOT NULL` | Wajib dalam `[-180, 180]` (`INVALID_COORDINATES`) |
| `geometry.coordinates[1]` | `latitude` | `float \| None` | `DoubleType()` | `DOUBLE PRECISION NOT NULL` | Wajib dalam `[-90, 90]` (`INVALID_COORDINATES`) |
| `geometry.coordinates[2]` | `depth_km` | `float \| None` | `DoubleType()` | `DOUBLE PRECISION NOT NULL` | Wajib `>= 0` (`NULL_OR_NEGATIVE_DEPTH`) |
| `properties.magType` | `magnitude_type` | `str \| None` | `StringType()` | `VARCHAR(20)` | Nullable (metadata instrumen) |
| `properties.alert` | `alert` | `str \| None` | `StringType()` | `VARCHAR(20) NOT NULL` | Impute `"none"` (99,53% null di API) |
| `properties.tsunami` | `tsunami` | `int \| None` | `IntegerType()` | `SMALLINT NOT NULL` | Impute `0` jika null (`0` atau `1`) |
| `properties.sig` | `significance` | `int \| None` | `IntegerType()` | `INTEGER NOT NULL` | Impute `0` jika null |
| `properties.type` | `event_type` | `str \| None` | `StringType()` | `VARCHAR(50) NOT NULL` | Impute `"earthquake"` jika null |
| `properties.status` | `status` | `str \| None` | `StringType()` | `VARCHAR(30)` | Nullable (`reviewed` / `automatic`) |
| `properties.felt` | `felt` | `int \| None` | `IntegerType()` | `INTEGER` | Nullable (96,69% null di API) |
| `properties.cdi` | `cdi` | `float \| None` | `DoubleType()` | `DOUBLE PRECISION` | Nullable (96,69% null di API) |
| `properties.mmi` | `mmi` | `float \| None` | `DoubleType()` | `DOUBLE PRECISION` | Nullable (95,54% null di API) |
| `properties.rms` | `rms` | `float \| None` | `DoubleType()` | `DOUBLE PRECISION` | Nullable |
| `properties.url` | `url` | `str \| None` | `StringType()` | `TEXT` | Tautan detail event USGS |

## 2. Kolom Turunan (*Feature Engineering* — Role 2)

| Kolom Turunan | Tipe PySpark | Tipe PostgreSQL | Sumber / Aturan Pembentukan |
| :--- | :--- | :--- | :--- |
| `magnitude_category` | `StringType()` | `VARCHAR(20)` | `Minor` (`<3`), `Light` (`3–<4`), `Moderate` (`4–<5`), `Strong` (`>=5`) |
| `depth_category` | `StringType()` | `VARCHAR(20)` | `Shallow` (`<70 km`), `Intermediate` (`70–300 km`), `Deep` (`>300 km`) |
| `event_date_utc` | `DateType()` | `DATE` | `F.to_date(event_time)` pada sesi `UTC` |
| `event_hour_utc` | `IntegerType()` | `SMALLINT` | `F.hour(event_time)` (`0–23` UTC) |
| `event_day_of_week` | `StringType()` | `VARCHAR(15)` | `F.date_format(event_time, "EEEE")` |
| `event_day_num` | `IntegerType()` | `SMALLINT` | `F.dayofweek(event_time)` (`1–7`) |
| `region_raw` | `StringType()` | `TEXT` | Ekstraksi teks setelah koma terakhir dari `place` |
| `country_region` | `StringType()` | `VARCHAR(120)` | Normalisasi negara bagian/samudra + fallback bounding-box koordinat |
| `ingested_run_id` | `StringType()` | `VARCHAR(64)` | Lineage ID eksekusi pipeline (`pipeline_run_audit.run_id`) |
