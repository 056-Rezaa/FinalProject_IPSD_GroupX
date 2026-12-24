"""
Final Project IPSD: Time-Windowed Cloud Data Platform — Global Earthquake Analytics
File: app.py
Role Attribution: Role 3 (Dashboard & Cloud Deployment Engineer — L200240056 Reza Dimas Putra)
Stack: USGS API -> PySpark (Colab) -> Supabase PostgreSQL (Session Pooler) -> Streamlit Cloud
"""

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# ==============================================================================
# PAGE CONFIGURATION
# ==============================================================================
st.set_page_config(
    page_title="Global Earthquake Analytics Platform | IPSD Capstone",
    page_icon="🌍",
    layout="wide",
    initial_sidebar_state="expanded",
)

MAG_ORDER = ["Minor", "Light", "Moderate", "Strong"]
DEPTH_ORDER = ["Shallow", "Intermediate", "Deep"]
DAY_ORDER = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"]

MAG_COLORS = {
    "Minor": "#38bdf8",
    "Light": "#22c55e",
    "Moderate": "#f59e0b",
    "Strong": "#ef4444",
}
DEPTH_COLORS = {
    "Shallow": "#ef4444",
    "Intermediate": "#f59e0b",
    "Deep": "#3b82f6",
}


# ==============================================================================
# DATABASE CONNECTION & CACHED DATA LOADERS (SUPABASE IPv4 SESSION POOLER)
# ==============================================================================
@st.cache_resource
def get_engine():
    if "database" not in st.secrets:
        raise KeyError(
            "Konfigurasi `[database]` tidak ditemukan di Streamlit Secrets. "
            "Tambahkan host, port, dbname, user, dan password Supabase Session Pooler di App Settings -> Secrets."
        )
    cfg = st.secrets["database"]
    url = URL.create(
        drivername="postgresql+psycopg2",
        username=cfg["user"],
        password=cfg["password"],
        host=cfg["host"],
        port=int(cfg["port"]),
        database=cfg["dbname"],
        query={"sslmode": "require"},
    )
    return create_engine(
        url,
        pool_pre_ping=True,
        pool_size=3,
        max_overflow=2,
        pool_recycle=300,
    )


@st.cache_data(ttl=300)
def load_warehouse_data():
    engine = get_engine()
    with engine.connect() as conn:
        df_clean = pd.read_sql(
            text("SELECT * FROM public.earthquakes_clean ORDER BY event_time DESC"),
            conn,
        )
        df_sum_mag = pd.read_sql(
            text("SELECT * FROM public.earthquakes_summary_magnitude ORDER BY total_events DESC"),
            conn,
        )
        df_sum_depth = pd.read_sql(
            text("SELECT * FROM public.earthquakes_summary_depth ORDER BY total_events DESC"),
            conn,
        )
        df_sum_daily = pd.read_sql(
            text("SELECT * FROM public.earthquakes_summary_daily ORDER BY event_date_utc ASC"),
            conn,
        )
        df_sum_hourly = pd.read_sql(
            text("SELECT * FROM public.earthquakes_summary_hourly ORDER BY event_hour_utc ASC"),
            conn,
        )
        df_sum_region = pd.read_sql(
            text("SELECT * FROM public.earthquakes_summary_region ORDER BY total_events DESC"),
            conn,
        )
        df_audit = pd.read_sql(
            text("SELECT * FROM public.pipeline_run_audit ORDER BY executed_at DESC LIMIT 50"),
            conn,
        )
        df_quarantine_summary = pd.read_sql(
            text(
                """
                SELECT rejection_reason, COUNT(*) AS rejected_count
                FROM public.earthquakes_quarantine
                GROUP BY rejection_reason
                ORDER BY rejected_count DESC
                """
            ),
            conn,
        )
        df_quarantine_sample = pd.read_sql(
            text(
                """
                SELECT run_id, raw_id, magnitude, depth_km, latitude, longitude,
                       event_time, place, rejection_reason, quarantined_at
                FROM public.earthquakes_quarantine
                ORDER BY quarantined_at DESC
                LIMIT 200
                """
            ),
            conn,
        )

    # Normalisasi tipe datetime UTC di pandas
    if not df_clean.empty:
        df_clean["event_time"] = pd.to_datetime(df_clean["event_time"], utc=True)
        df_clean["event_date_utc"] = pd.to_datetime(df_clean["event_date_utc"]).dt.date
        df_clean["alert"] = df_clean["alert"].fillna("none").astype(str)
        df_clean["event_type"] = df_clean["event_type"].fillna("earthquake").astype(str)
        df_clean["country_region"] = df_clean["country_region"].fillna("Unknown").astype(str)
        df_clean["tsunami"] = df_clean["tsunami"].fillna(0).astype(int)
        df_clean["significance"] = df_clean["significance"].fillna(0).astype(int)

    return {
        "clean": df_clean,
        "sum_mag": df_sum_mag,
        "sum_depth": df_sum_depth,
        "sum_daily": df_sum_daily,
        "sum_hourly": df_sum_hourly,
        "sum_region": df_sum_region,
        "audit": df_audit,
        "quarantine_summary": df_quarantine_summary,
        "quarantine_sample": df_quarantine_sample,
    }


# ==============================================================================
# HEADER
# ==============================================================================
header_left, header_right = st.columns([5, 1])
with header_left:
    st.title("🌍 Global Earthquake Time-Windowed Analytics Platform")
    st.caption(
        "End-to-End Cloud Data Platform: USGS FDSNWS REST API (UTC Window) → "
        "PySpark Quality Gates (Google Colab) → Supabase PostgreSQL (IPv4 Session Pooler) → Streamlit Cloud"
    )
with header_right:
    st.write("")
    if st.button("🔄 Refresh DB", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

try:
    data = load_warehouse_data()
except Exception as err:
    st.error(f"Gagal terhubung ke Supabase PostgreSQL: {err}")
    st.info(
        "Pastikan `sql/schema.sql` sudah dijalankan di Supabase, Colab ETL Notebook sudah di-run, "
        "dan kredensial `[database]` (IPv4 Session Pooler) telah diatur di Streamlit Secrets."
    )
    st.stop()

df_clean = data["clean"]
df_audit = data["audit"]

if df_clean.empty:
    st.warning("Tabel `public.earthquakes_clean` masih kosong. Jalankan Colab ETL Notebook terlebih dahulu.")
    st.stop()

total_db_events = len(df_clean)

# ==============================================================================
# SIDEBAR MULTI-FILTER CONTROLS (BAGIAN 2.3)
# ==============================================================================
st.sidebar.header("🎛️ Multi-Dimensional Filters")

# 1. Filter Rentang Tanggal & Jam UTC
min_date = df_clean["event_date_utc"].min()
max_date = df_clean["event_date_utc"].max()
st.sidebar.subheader("1. Rentang Waktu (UTC)")
selected_dates = st.sidebar.date_input(
    "Tanggal Event (UTC)",
    value=(min_date, max_date),
    min_value=min_date,
    max_value=max_date,
)
if isinstance(selected_dates, tuple) and len(selected_dates) == 2:
    start_date, end_date = selected_dates
else:
    start_date = end_date = selected_dates[0] if isinstance(selected_dates, tuple) else selected_dates

hour_range = st.sidebar.slider("Rentang Jam UTC (00–23)", 0, 23, (0, 23))

# 2. Filter Negara / Wilayah (Searchable Multi-Select + Keyword)
st.sidebar.subheader("2. Negara / Wilayah")
all_regions = sorted(df_clean["country_region"].unique().tolist())
selected_regions = st.sidebar.multiselect(
    "Pilih Negara / Wilayah (kosong = semua)",
    options=all_regions,
    default=[],
    placeholder="Cari mis. Indonesia, Japan, United States...",
)
search_place = st.sidebar.text_input(
    "Cari Kata Kunci Lokasi (`place`)",
    placeholder="Mis. Alaska, Sumatra, Tonga...",
)

# 3. Filter Magnitudo & Kedalaman (Numerik + Kategorikal)
st.sidebar.subheader("3. Magnitudo & Kedalaman")
mag_min_db = float(df_clean["magnitude"].min())
mag_max_db = float(max(df_clean["magnitude"].max(), mag_min_db + 0.1))
mag_range = st.sidebar.slider(
    "Rentang Magnitudo",
    min_value=round(mag_min_db, 1),
    max_value=round(mag_max_db + 0.1, 1),
    value=(round(mag_min_db, 1), round(mag_max_db + 0.1, 1)),
    step=0.1,
)
selected_mag_cats = st.sidebar.multiselect(
    "Magnitude Category",
    options=MAG_ORDER,
    default=MAG_ORDER,
)

depth_min_db = float(df_clean["depth_km"].min())
depth_max_db = float(max(df_clean["depth_km"].max(), depth_min_db + 1.0))
depth_range = st.sidebar.slider(
    "Rentang Kedalaman (km)",
    min_value=0.0,
    max_value=float(int(depth_max_db) + 1),
    value=(0.0, float(int(depth_max_db) + 1)),
    step=5.0,
)
selected_depth_cats = st.sidebar.multiselect(
    "Depth Category",
    options=DEPTH_ORDER,
    default=DEPTH_ORDER,
)

# 4. Filter Risiko Domain (Tsunami, Alert Level, Event Type)
st.sidebar.subheader("4. Risiko Domain")
tsunami_filter = st.sidebar.selectbox(
    "Flag Tsunami",
    options=["All Events", "Tsunami Alert Only (1)", "No Tsunami (0)"],
    index=0,
)
all_alerts = sorted(df_clean["alert"].unique().tolist())
selected_alerts = st.sidebar.multiselect(
    "PAGER Alert Level",
    options=all_alerts,
    default=all_alerts,
)
all_types = sorted(df_clean["event_type"].unique().tolist())
selected_types = st.sidebar.multiselect(
    "Event Type",
    options=all_types,
    default=all_types,
)

# ==============================================================================
# APPLY FILTERS
# ==============================================================================
mask = (
    (df_clean["event_date_utc"] >= start_date)
    & (df_clean["event_date_utc"] <= end_date)
    & (df_clean["event_hour_utc"] >= hour_range[0])
    & (df_clean["event_hour_utc"] <= hour_range[1])
    & (df_clean["magnitude"] >= mag_range[0])
    & (df_clean["magnitude"] <= mag_range[1])
    & (df_clean["magnitude_category"].isin(selected_mag_cats))
    & (df_clean["depth_km"] >= depth_range[0])
    & (df_clean["depth_km"] <= depth_range[1])
    & (df_clean["depth_category"].isin(selected_depth_cats))
    & (df_clean["alert"].isin(selected_alerts))
    & (df_clean["event_type"].isin(selected_types))
)

if selected_regions:
    mask &= df_clean["country_region"].isin(selected_regions)
if search_place.strip():
    mask &= df_clean["place"].str.contains(search_place.strip(), case=False, na=False)
if tsunami_filter == "Tsunami Alert Only (1)":
    mask &= df_clean["tsunami"] == 1
elif tsunami_filter == "No Tsunami (0)":
    mask &= df_clean["tsunami"] == 0

filtered = df_clean[mask].copy()
filtered_count = len(filtered)
pct_of_db = (filtered_count / total_db_events * 100.0) if total_db_events else 0.0

# Active Filter Context Banner
region_label = ", ".join(selected_regions[:4]) + ("..." if len(selected_regions) > 4 else "") if selected_regions else "Semua Wilayah"
st.info(
    f"**Active UTC Window:** `{start_date}` s.d. `{end_date}` (Jam `{hour_range[0]:02d}:00–{hour_range[1]:02d}:59 UTC`)  |  "
    f"**Wilayah:** `{region_label}`  |  "
    f"**Magnitudo:** `{mag_range[0]:.1f}–{mag_range[1]:.1f}`  |  "
    f"**Kedalaman:** `{depth_range[0]:.0f}–{depth_range[1]:.0f} km`  |  "
    f"**Menampilkan:** **{filtered_count:,}** dari **{total_db_events:,}** total event di database ({pct_of_db:.1f}%)"
)

# ==============================================================================
# KPI SUMMARY CARDS (FILTERED vs TOTAL IN DATABASE)
# ==============================================================================
k1, k2, k3, k4, k5, k6 = st.columns(6)
k1.metric(
    "Filtered Events",
    f"{filtered_count:,}",
    delta=f"of {total_db_events:,} in DB",
    delta_color="off",
)
k2.metric(
    "Avg Magnitude",
    f"{filtered['magnitude'].mean():.2f}" if filtered_count else "0.00",
    delta=f"DB avg: {df_clean['magnitude'].mean():.2f}",
    delta_color="off",
)
k3.metric(
    "Max Magnitude",
    f"{filtered['magnitude'].max():.2f}" if filtered_count else "0.00",
    delta=f"DB max: {df_clean['magnitude'].max():.2f}",
    delta_color="off",
)
k4.metric(
    "Avg Depth (km)",
    f"{filtered['depth_km'].mean():.1f}" if filtered_count else "0.0",
    delta=f"Shallow: {(filtered['depth_category'] == 'Shallow').sum():,}" if filtered_count else "Shallow: 0",
    delta_color="off",
)
k5.metric(
    "Tsunami Alerts",
    f"{int(filtered['tsunami'].sum()):,}" if filtered_count else "0",
    delta=f"DB total: {int(df_clean['tsunami'].sum()):,}",
    delta_color="off",
)
k6.metric(
    "Avg Significance",
    f"{filtered['significance'].mean():.1f}" if filtered_count else "0.0",
    delta=f"Max: {int(filtered['significance'].max()):,}" if filtered_count else "Max: 0",
    delta_color="off",
)

# ==============================================================================
# MULTI-VIEW ANALYTICAL TABS
# ==============================================================================
tab1, tab2, tab3, tab4, tab5 = st.tabs([
    "🗺️ Overview & Epicenter Map",
    "📊 Severity, Depth & Risk",
    "🌎 Geographic Impact",
    "🔎 Data Explorer",
    "🛡️ Pipeline Audit & Data Quality",
])

# ------------------------------------------------------------------------------
# TAB 1: OVERVIEW, INTERACTIVE MAP & TIME-SERIES TRENDS
# ------------------------------------------------------------------------------
with tab1:
    st.subheader("Interactive Global Earthquake Epicenter Map")
    if filtered.empty:
        st.warning("Tidak ada event yang cocok dengan kombinasi filter saat ini.")
    else:
        map_df = filtered.copy()
        map_df["marker_size"] = (map_df["magnitude"].clip(lower=0.5) ** 2).clip(lower=4, upper=45)
        map_df["event_time_str"] = map_df["event_time"].dt.strftime("%Y-%m-%d %H:%M:%S UTC")

        map_color_by = st.radio(
            "Warnai titik episentrum berdasarkan:",
            options=["magnitude_category", "depth_category"],
            horizontal=True,
        )
        color_map = MAG_COLORS if map_color_by == "magnitude_category" else DEPTH_COLORS

        if hasattr(px, "scatter_map"):
            fig_map = px.scatter_map(
                map_df,
                lat="latitude",
                lon="longitude",
                color=map_color_by,
                size="marker_size",
                size_max=22,
                color_discrete_map=color_map,
                hover_name="place",
                hover_data={
                    "country_region": True,
                    "event_time_str": True,
                    "magnitude": ":.2f",
                    "depth_km": ":.1f",
                    "tsunami": True,
                    "alert": True,
                    "significance": True,
                    "latitude": ":.3f",
                    "longitude": ":.3f",
                    "marker_size": False,
                },
                zoom=1.3,
                height=500,
                map_style="open-street-map",
            )
        else:
            fig_map = px.scatter_mapbox(
                map_df,
                lat="latitude",
                lon="longitude",
                color=map_color_by,
                size="marker_size",
                size_max=22,
                color_discrete_map=color_map,
                hover_name="place",
                hover_data={
                    "country_region": True,
                    "event_time_str": True,
                    "magnitude": ":.2f",
                    "depth_km": ":.1f",
                    "tsunami": True,
                    "alert": True,
                    "significance": True,
                    "marker_size": False,
                },
                zoom=1.3,
                height=500,
                mapbox_style="open-street-map",
            )
        fig_map.update_layout(margin=dict(l=0, r=0, t=10, b=0))
        st.plotly_chart(fig_map, use_container_width=True)

        # Time-Series Trends (Daily & Hourly UTC)
        st.divider()
        ts_col1, ts_col2 = st.columns(2)
        with ts_col1:
            st.subheader("Daily Earthquake Trend (UTC)")
            daily_filt = (
                filtered.groupby("event_date_utc", as_index=False)
                .agg(
                    total_events=("id", "count"),
                    avg_magnitude=("magnitude", "mean"),
                    max_magnitude=("magnitude", "max"),
                )
                .sort_values("event_date_utc")
            )
            fig_daily = go.Figure()
            fig_daily.add_trace(
                go.Bar(
                    x=daily_filt["event_date_utc"],
                    y=daily_filt["total_events"],
                    name="Total Events",
                    marker_color="#38bdf8",
                )
            )
            fig_daily.add_trace(
                go.Scatter(
                    x=daily_filt["event_date_utc"],
                    y=daily_filt["max_magnitude"],
                    name="Max Magnitude",
                    yaxis="y2",
                    mode="lines+markers",
                    line=dict(color="#ef4444", width=2.5),
                )
            )
            fig_daily.update_layout(
                xaxis_title="Date (UTC)",
                yaxis=dict(title="Total Events"),
                yaxis2=dict(title="Max Magnitude", overlaying="y", side="right"),
                legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
                height=370,
            )
            st.plotly_chart(fig_daily, use_container_width=True)

        with ts_col2:
            st.subheader("Hourly Activity Pattern (00–23 UTC)")
            hourly_filt = (
                filtered.groupby("event_hour_utc", as_index=False)
                .agg(total_events=("id", "count"), avg_magnitude=("magnitude", "mean"))
                .sort_values("event_hour_utc")
            )
            fig_hourly = px.area(
                hourly_filt,
                x="event_hour_utc",
                y="total_events",
                markers=True,
                hover_data={"avg_magnitude": ":.2f"},
                labels={"event_hour_utc": "Hour of Day (UTC)", "total_events": "Event Count"},
                height=370,
            )
            fig_hourly.update_xaxes(dtick=2)
            st.plotly_chart(fig_hourly, use_container_width=True)

        # Day-of-Week Distribution
        dow_filt = (
            filtered.groupby("event_day_of_week", as_index=False)
            .agg(total_events=("id", "count"), avg_magnitude=("magnitude", "mean"))
        )
        fig_dow = px.bar(
            dow_filt,
            x="event_day_of_week",
            y="total_events",
            text="total_events",
            color="avg_magnitude",
            color_continuous_scale="Viridis",
            category_orders={"event_day_of_week": DAY_ORDER},
            title="Events by Day of Week (UTC)",
            labels={"event_day_of_week": "Day of Week (UTC)", "total_events": "Events", "avg_magnitude": "Avg Mag"},
            height=300,
        )
        st.plotly_chart(fig_dow, use_container_width=True)

# ------------------------------------------------------------------------------
# TAB 2: SEVERITY, DEPTH & CROSS-DIMENSIONAL RISK ANALYTICS
# ------------------------------------------------------------------------------
with tab2:
    if filtered.empty:
        st.warning("Tidak ada data pada filter saat ini.")
    else:
        c_mag1, c_mag2 = st.columns(2)
        with c_mag1:
            st.subheader("Events by Magnitude Category")
            mag_counts = (
                filtered.groupby("magnitude_category", as_index=False)
                .agg(
                    total_events=("id", "count"),
                    avg_mag=("magnitude", "mean"),
                    avg_sig=("significance", "mean"),
                )
            )
            fig_mag_bar = px.bar(
                mag_counts,
                x="magnitude_category",
                y="total_events",
                color="magnitude_category",
                color_discrete_map=MAG_COLORS,
                category_orders={"magnitude_category": MAG_ORDER},
                text="total_events",
                hover_data={"avg_mag": ":.2f", "avg_sig": ":.1f"},
                labels={"magnitude_category": "Magnitude Tier", "total_events": "Events"},
            )
            st.plotly_chart(fig_mag_bar, use_container_width=True)

        with c_mag2:
            st.subheader("Magnitude Distribution Histogram")
            fig_mag_hist = px.histogram(
                filtered,
                x="magnitude",
                nbins=30,
                color="magnitude_category",
                color_discrete_map=MAG_COLORS,
                category_orders={"magnitude_category": MAG_ORDER},
                labels={"magnitude": "Magnitude", "count": "Events"},
            )
            st.plotly_chart(fig_mag_hist, use_container_width=True)

        c_dep1, c_dep2 = st.columns(2)
        with c_dep1:
            st.subheader("Events by Depth Category")
            depth_counts = (
                filtered.groupby("depth_category", as_index=False)
                .agg(
                    total_events=("id", "count"),
                    avg_depth=("depth_km", "mean"),
                    avg_sig=("significance", "mean"),
                    tsunami_events=("tsunami", "sum"),
                )
            )
            fig_depth_bar = px.bar(
                depth_counts,
                x="depth_category",
                y="total_events",
                color="depth_category",
                color_discrete_map=DEPTH_COLORS,
                category_orders={"depth_category": DEPTH_ORDER},
                text="total_events",
                hover_data={"avg_depth": ":.1f", "avg_sig": ":.1f", "tsunami_events": True},
                labels={"depth_category": "Depth Zone", "total_events": "Events"},
            )
            st.plotly_chart(fig_depth_bar, use_container_width=True)

        with c_dep2:
            st.subheader("Depth Distribution Histogram (km)")
            fig_depth_hist = px.histogram(
                filtered,
                x="depth_km",
                nbins=30,
                color="depth_category",
                color_discrete_map=DEPTH_COLORS,
                category_orders={"depth_category": DEPTH_ORDER},
                labels={"depth_km": "Depth (km)", "count": "Events"},
            )
            st.plotly_chart(fig_depth_hist, use_container_width=True)

        st.divider()
        st.subheader("Cross-Dimensional Analysis: Depth vs Magnitude, Tsunami & Significance")
        fig_scatter = px.scatter(
            filtered,
            x="depth_km",
            y="magnitude",
            color="depth_category",
            color_discrete_map=DEPTH_COLORS,
            size=filtered["significance"].clip(lower=10),
            symbol="tsunami",
            hover_name="place",
            hover_data=["country_region", "significance", "alert", "event_type"],
            category_orders={"depth_category": DEPTH_ORDER},
            labels={"depth_km": "Depth (km)", "magnitude": "Magnitude", "tsunami": "Tsunami Flag"},
            height=430,
        )
        st.plotly_chart(fig_scatter, use_container_width=True)

        st.markdown("**Ringkasan Korelasi Zona Kedalaman terhadap Tingkat Keparahan & Risiko:**")
        cross_tbl = (
            filtered.groupby("depth_category", as_index=False)
            .agg(
                total_events=("id", "count"),
                avg_magnitude=("magnitude", "mean"),
                max_magnitude=("magnitude", "max"),
                avg_significance=("significance", "mean"),
                max_significance=("significance", "max"),
                tsunami_alerts=("tsunami", "sum"),
                pager_alerts=("alert", lambda s: (s != "none").sum()),
            )
        )
        cross_tbl["avg_magnitude"] = cross_tbl["avg_magnitude"].round(2)
        cross_tbl["avg_significance"] = cross_tbl["avg_significance"].round(2)
        st.dataframe(cross_tbl, use_container_width=True, hide_index=True)

        with st.expander("📦 Lihat Tabel Pre-Aggregated Warehouse di Supabase (Full Window)"):
            w1, w2 = st.columns(2)
            with w1:
                st.caption("`public.earthquakes_summary_magnitude`")
                st.dataframe(data["sum_mag"], use_container_width=True, hide_index=True)
            with w2:
                st.caption("`public.earthquakes_summary_depth`")
                st.dataframe(data["sum_depth"], use_container_width=True, hide_index=True)

# ------------------------------------------------------------------------------
# TAB 3: GEOGRAPHIC IMPACT
# ------------------------------------------------------------------------------
with tab3:
    if filtered.empty:
        st.warning("Tidak ada data pada filter saat ini.")
    else:
        top_n = st.slider("Tampilkan Top-N Negara / Wilayah Terdampak:", 5, 25, 15)
        reg_filt = (
            filtered.groupby("country_region", as_index=False)
            .agg(
                total_events=("id", "count"),
                avg_magnitude=("magnitude", "mean"),
                max_magnitude=("magnitude", "max"),
                avg_depth_km=("depth_km", "mean"),
                shallow_events=("depth_category", lambda s: (s == "Shallow").sum()),
                tsunami_events=("tsunami", "sum"),
                avg_significance=("significance", "mean"),
            )
            .sort_values("total_events", ascending=False)
        )
        top_reg = reg_filt.head(top_n)

        g1, g2 = st.columns([1.2, 1])
        with g1:
            st.subheader(f"Top {top_n} Most Impacted Countries / Regions")
            fig_reg_bar = px.bar(
                top_reg.sort_values("total_events", ascending=True),
                x="total_events",
                y="country_region",
                orientation="h",
                color="max_magnitude",
                color_continuous_scale="YlOrRd",
                text="total_events",
                hover_data={"avg_magnitude": ":.2f", "avg_depth_km": ":.1f", "tsunami_events": True},
                labels={"total_events": "Total Events", "country_region": "Country / Region", "max_magnitude": "Max Mag"},
                height=480,
            )
            st.plotly_chart(fig_reg_bar, use_container_width=True)

        with g2:
            st.subheader("Regional Frequency vs Max Magnitude")
            fig_reg_bubble = px.scatter(
                top_reg,
                x="total_events",
                y="max_magnitude",
                size="avg_significance",
                color="avg_depth_km",
                color_continuous_scale="Turbo",
                hover_name="country_region",
                text="country_region",
                labels={
                    "total_events": "Event Count",
                    "max_magnitude": "Max Magnitude",
                    "avg_depth_km": "Avg Depth (km)",
                },
                height=480,
            )
            fig_reg_bubble.update_traces(textposition="top center", textfont_size=10)
            st.plotly_chart(fig_reg_bubble, use_container_width=True)

        st.subheader("Regional Summary Breakdown (Filtered)")
        display_reg = reg_filt.copy()
        for c in ["avg_magnitude", "max_magnitude", "avg_depth_km", "avg_significance"]:
            display_reg[c] = display_reg[c].round(2)
        st.dataframe(display_reg, use_container_width=True, hide_index=True)

# ------------------------------------------------------------------------------
# TAB 4: SEARCHABLE DATA EXPLORER
# ------------------------------------------------------------------------------
with tab4:
    st.subheader("Searchable Clean Earthquake Records Explorer")
    exp_col1, exp_col2, exp_col3 = st.columns([2, 1, 1])
    with exp_col1:
        quick_search = st.text_input("Quick Filter (ID, Place, Region, Type)", placeholder="Ketik kata kunci...")
    with exp_col2:
        sort_by = st.selectbox("Urutkan Berdasarkan", ["event_time", "magnitude", "depth_km", "significance"])
    with exp_col3:
        sort_asc = st.checkbox("Ascending", value=False)

    explorer_df = filtered.copy()
    if quick_search.strip():
        q = quick_search.strip()
        explorer_df = explorer_df[
            explorer_df["id"].str.contains(q, case=False, na=False)
            | explorer_df["place"].str.contains(q, case=False, na=False)
            | explorer_df["country_region"].str.contains(q, case=False, na=False)
            | explorer_df["event_type"].str.contains(q, case=False, na=False)
        ]
    explorer_df = explorer_df.sort_values(sort_by, ascending=sort_asc)

    display_cols = [
        "id", "event_time", "country_region", "place", "magnitude", "magnitude_category",
        "depth_km", "depth_category", "tsunami", "alert", "significance", "event_type",
        "latitude", "longitude", "url",
    ]
    existing_cols = [c for c in display_cols if c in explorer_df.columns]
    st.caption(f"Menampilkan {len(explorer_df):,} record hasil filter.")
    st.dataframe(
        explorer_df[existing_cols],
        use_container_width=True,
        hide_index=True,
        column_config={
            "url": st.column_config.LinkColumn("USGS Detail", display_text="Open USGS"),
            "event_time": st.column_config.DatetimeColumn("Event Time (UTC)", format="YYYY-MM-DD HH:mm:ss"),
            "magnitude": st.column_config.NumberColumn("Magnitude", format="%.2f"),
            "depth_km": st.column_config.NumberColumn("Depth (km)", format="%.1f"),
        },
    )

    csv_bytes = explorer_df[existing_cols].to_csv(index=False).encode("utf-8")
    st.download_button(
        label="⬇️ Download Filtered Data as CSV",
        data=csv_bytes,
        file_name=f"earthquakes_filtered_{start_date}_to_{end_date}.csv",
        mime="text/csv",
    )

# ------------------------------------------------------------------------------
# TAB 5: PIPELINE AUDIT TRAIL & DATA QUALITY QUARANTINE
# ------------------------------------------------------------------------------
with tab5:
    st.subheader("Pipeline Run-Audit History (`public.pipeline_run_audit`)")
    if df_audit.empty:
        st.info("Belum ada riwayat run di `public.pipeline_run_audit`.")
    else:
        latest = df_audit.iloc[0]
        a1, a2, a3, a4, a5 = st.columns(5)
        a1.metric("Total Pipeline Runs", len(df_audit))
        a2.metric("Latest Status", str(latest["status"]))
        a3.metric("Latest Raw Count", f"{int(latest['raw_count']):,}")
        a4.metric("Latest Clean Count", f"{int(latest['clean_count']):,}")
        a5.metric("Latest Rejected", f"{int(latest['rejected_count']):,}")

        st.dataframe(df_audit, use_container_width=True, hide_index=True)

        if len(df_audit) >= 1:
            audit_plot = df_audit.sort_values("executed_at").tail(15)
            fig_audit = go.Figure()
            fig_audit.add_trace(go.Bar(x=audit_plot["run_id"], y=audit_plot["clean_count"], name="Clean Valid", marker_color="#22c55e"))
            fig_audit.add_trace(go.Bar(x=audit_plot["run_id"], y=audit_plot["rejected_count"], name="Quarantined / Rejected", marker_color="#ef4444"))
            fig_audit.update_layout(
                barmode="stack",
                title="Data Quality Yield per Pipeline Run",
                xaxis_title="Run ID",
                yaxis_title="Records",
                height=340,
            )
            st.plotly_chart(fig_audit, use_container_width=True)

    st.divider()
    st.subheader("Data Quality Quarantine Analysis (`public.earthquakes_quarantine`)")
    df_q_sum = data["quarantine_summary"]
    df_q_sample = data["quarantine_sample"]
    if df_q_sum.empty:
        st.success("Tidak ada record yang ditolak/quarantine tercatat saat ini.")
    else:
        q1, q2 = st.columns([1, 1.3])
        with q1:
            fig_q = px.bar(
                df_q_sum,
                x="rejected_count",
                y="rejection_reason",
                orientation="h",
                text="rejected_count",
                color="rejected_count",
                color_continuous_scale="Reds",
                title="Rejected Records by Quality Rule",
                labels={"rejected_count": "Count", "rejection_reason": "Rejection Reason"},
            )
            st.plotly_chart(fig_q, use_container_width=True)
        with q2:
            st.caption("Sampel Terbaru Record yang Di-Quarantine (maks. 200 baris)")
            st.dataframe(df_q_sample, use_container_width=True, hide_index=True)
