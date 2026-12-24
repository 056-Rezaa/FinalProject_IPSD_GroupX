# 🌍 Time-Windowed Cloud Data Platform — Global Earthquake Analytics

**Mata Kuliah:** Infrastructure and Platforms Data Science (IPSD)  
**Dosen Pengampu:** Reinal Ariyuda  
**Jenis Tugas:** Final Project (Kelompok — 3 Anggota)  
**Kelompok:** Group X  
**Repository GitHub:** https://github.com/056-Rezaa/FinalProject_IPSD_GroupX

---

## 1. Ringkasan Proyek

Platform data engineering *end-to-end* yang sepenuhnya dibangun di atas infrastruktur cloud gratis:

```text
USGS FDSNWS REST API (Explicit UTC ISO-8601 Time Window)
   └──► PySpark ETL di Google Colab (Window Slicing, Quality Gate & Quarantine, Multi-Dim Enrichment & Aggregation)
           └──► Supabase PostgreSQL via IPv4 Session Pooler (Idempotent UPSERT + 5 Summary Tables + Run-Audit Trail)
                   └──► GitHub & Streamlit Community Cloud (Multi-Filter, Multi-View Interactive Analytics Dashboard)
```

Berbeda dari demo pengantar yang hanya mengambil snapshot tetap `limit=200`, platform ini menerapkan:
- **Parameterized UTC Window Ingestion** (`2026-12-01T00:00:00Z` s.d. `2026-12-12T23:59:59Z`) dengan *daily sub-window slicing*, *offset pagination*, serta *HTTP retry / exponential backoff*.
- **PySpark Data Quality Gate & Quarantine** dengan *explicit schema enforcement* dan pelacakan alasan penolakan per record (`MISSING_ID`, `NULL_OR_NEGATIVE_MAGNITUDE`, `INVALID_COORDINATES`, `NULL_OR_NEGATIVE_DEPTH`, `OUT_OF_WINDOW_TIMESTAMP`, `DUPLICATE_EVENT_ID`).
- **Multi-Dimensional Feature Engineering & Pre-Aggregations** (severity tier, depth zone, fitur temporal UTC, serta ekstraksi & normalisasi negara/wilayah).
- **Idempotent Warehouse Load (`ON CONFLICT (id) DO UPDATE`)** + **Persistent Run-Audit Trail** (`pipeline_run_audit`).
- **Interactive Multi-Filter Streamlit Dashboard** yang terhubung aman ke Supabase melalui **IPv4 Session Pooler** dan **Streamlit Secrets**.

---

## 2. Anggota Kelompok & Pembagian Role

| No | Nama Lengkap | NIM | Role Utama | Artefak Utama & Cakupan Commit (3 Commit / Orang) |
| :-: | :--- | :--- | :--- | :--- |
| 1 | **Arifa Satya Wicaksana** | `L200240029` | **Role 1:** Ingestion & Time-Window Engineer | `src/ingestion_usgs.py`, `docs/schema_raw_to_spark.md`, `tests/test_utc_boundaries.py`, `README.md`, Colab Bagian 0–1 |
| 2 | **Ahmad Jordan Firdausi** | `L200240053` | **Role 2:** Spark & Warehouse Engineer | `sql/schema.sql`, `sql/verification_queries.sql`, `src/spark_transform.py`, `Colab_ETL_TimeWindowed_Earthquake_Pipeline.ipynb` (Bagian 2–5) |
| 3 | **Reza Dimas Putra** *(Repo Owner)* | `L200240056` | **Role 3:** Dashboard & Cloud Deployment Engineer | `.gitignore`, `requirements.txt`, `.streamlit/secrets.toml.example`, `app.py`, `links.txt`, deploy Streamlit Community Cloud + Secrets |
| 1–3 | **Seluruh Anggota** | — | **Role 4:** Architecture, QA & Reporting Lead | Diagram arsitektur, QA idempotency & edge-case (Colab Bagian 6), analisis domain & skalabilitas, `Report_FinalProject_IPSD_GroupX.pdf` |

---

## 3. Struktur Repository

```text
.
├── app.py                                              # [Role 3 - Reza] Aplikasi Streamlit Cloud multi-filter & multi-view
├── requirements.txt                                    # [Role 3 - Reza] Dependensi Python untuk Streamlit Community Cloud
├── Colab_ETL_TimeWindowed_Earthquake_Pipeline.ipynb    # [Role 1 & 2] Google Colab PySpark ETL & QA Notebook
├── src/
│   ├── ingestion_usgs.py                               # [Role 1 - Arifa] UTC Time-Windowed USGS Extractor + Slicing + Retry
│   └── spark_transform.py                              # [Role 2 - Jordan] PySpark Quality Gates, Feature Engineering & Aggregations
├── sql/
│   ├── schema.sql                                      # [Role 2 - Jordan] DDL PostgreSQL lengkap (8 tabel + 9 indexes)
│   └── verification_queries.sql                        # [Role 2 - Jordan] Query SQL verifikasi QA, idempotency & insight domain
├── tests/
│   └── test_utc_boundaries.py                          # [Role 1 - Arifa] Unit test integritas batas UTC & normalisasi JSON
├── docs/
│   └── schema_raw_to_spark.md                          # [Role 1 - Arifa] Dokumentasi kontrak schema Raw JSON -> Spark -> Postgres
├── .streamlit/
│   └── secrets.toml.example                            # [Role 3 - Reza] Template kredensial Supabase Session Pooler
├── .gitignore                                          # [Role 3 - Reza] Mencegah secrets.toml ter-commit ke GitHub
├── links.txt                                           # [Role 3 - Reza] Tautan resmi GitHub Repository & Live Streamlit URL
└── README.md                                           # [Role 1 & 3] Dokumentasi proyek ini
```

---

## 4. Panduan Reproduksi & Deployment

### Langkah 1 — Setup Schema Supabase PostgreSQL
1. Buka proyek **Supabase** → masuk ke **SQL Editor**.
2. Jalankan seluruh isi file [`sql/schema.sql`](sql/schema.sql) untuk membuat 8 tabel (`earthquakes_clean`, `earthquakes_quarantine`, 5 summary tables, dan `pipeline_run_audit`) beserta index-nya.
3. Ambil kredensial koneksi dari **Connect → Session Pooler (IPv4 compatible, port `5432`)**.

### Langkah 2 — Jalankan PySpark ETL di Google Colab
1. Unggah `Colab_ETL_TimeWindowed_Earthquake_Pipeline.ipynb` ke Google Colab.
2. Pada panel kiri Colab (**Secrets 🔑**), tambahkan 5 kunci berikut dan aktifkan *Notebook access*:
   - `SUPABASE_HOST`
   - `SUPABASE_PORT` (`5432`)
   - `SUPABASE_DB` (`postgres`)
   - `SUPABASE_USER` (`postgres.<project_ref>`)
   - `SUPABASE_PASSWORD`
3. Jalankan seluruh cell dari **Bagian 0** sampai **Bagian 6** (*Run All*).
4. Verifikasi di Supabase SQL Editor menggunakan [`sql/verification_queries.sql`](sql/verification_queries.sql).

### Langkah 3 — Deploy Dashboard di Streamlit Community Cloud
1. Push repository ini ke GitHub (**public repository**), pastikan `.streamlit/secrets.toml` **TIDAK** ikut ter-commit.
2. Buka [share.streamlit.io](https://share.streamlit.io) → **Create app** → pilih repository, branch `main`, dan main file `app.py`.
3. Buka **Advanced Settings → Secrets** dan tempel format berikut (menggunakan kredensial Session Pooler):
   ```toml
   [database]
   host = "aws-0-ap-southeast-1.pooler.supabase.com"
   port = 5432
   dbname = "postgres"
   user = "postgres.<PROJECT_REF>"
   password = "<PASSWORD_SUPABASE>"
   ```
4. Klik **Deploy!** dan uji seluruh kombinasi filter (rentang UTC, negara/wilayah, magnitudo, kedalaman, tsunami/alert).

---

## 5. Tautan Deployment

- **GitHub Repository:** https://github.com/056-Rezaa/FinalProject_IPSD_GroupX
- **Live Streamlit Cloud Dashboard:** `[ISI URL STREAMLIT COMMUNITY CLOUD SETELAH DEPLOY]`
