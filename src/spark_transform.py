"""
Final Project IPSD: PySpark Quality Gates, Feature Engineering & Multi-Dimensional Aggregations
File: src/spark_transform.py
Role Attribution: Role 2 — Spark & Warehouse Engineer (L200240053 - Ahmad Jordan Firdausi)

Modul PySpark reusable (digunakan oleh Colab ETL Notebook) untuk:
1. Explicit StructType Schema Enforcement
2. Data Quality Gate & Quarantine dengan alasan penolakan spesifik + deduplikasi deterministik
3. Feature Engineering Multidimensi (severity, depth, temporal UTC, normalisasi geografi)
4. Pembentukan 5 pre-aggregated summary tables
"""

from itertools import chain
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

RAW_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("magnitude", DoubleType(), True),
    StructField("place", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("updated_time", TimestampType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("depth_km", DoubleType(), True),
    StructField("magnitude_type", StringType(), True),
    StructField("alert", StringType(), True),
    StructField("tsunami", IntegerType(), True),
    StructField("significance", IntegerType(), True),
    StructField("event_type", StringType(), True),
    StructField("status", StringType(), True),
    StructField("felt", IntegerType(), True),
    StructField("cdi", DoubleType(), True),
    StructField("mmi", DoubleType(), True),
    StructField("rms", DoubleType(), True),
    StructField("url", StringType(), True),
])

REGION_NORMALIZATION_MAP = {
    "CA": "United States", "California": "United States",
    "AK": "United States", "Alaska": "United States",
    "HI": "United States", "Hawaii": "United States",
    "NV": "United States", "Nevada": "United States",
    "OK": "United States", "Oklahoma": "United States",
    "TX": "United States", "Texas": "United States",
    "WA": "United States", "Washington": "United States",
    "OR": "United States", "Oregon": "United States",
    "UT": "United States", "Utah": "United States",
    "ID": "United States", "Idaho": "United States",
    "MT": "United States", "Montana": "United States",
    "WY": "United States", "Wyoming": "United States",
    "NM": "United States", "New Mexico": "United States",
    "AZ": "United States", "Arizona": "United States",
    "CO": "United States", "Colorado": "United States",
    "KS": "United States", "Kansas": "United States",
    "MO": "United States", "Missouri": "United States",
    "TN": "United States", "Tennessee": "United States",
    "AR": "United States", "Arkansas": "United States",
    "SC": "United States", "South Carolina": "United States",
    "NC": "United States", "North Carolina": "United States",
    "VA": "United States", "Virginia": "United States",
    "NY": "United States", "New York": "United States",
    "NJ": "United States", "New Jersey": "United States",
    "PA": "United States", "Pennsylvania": "United States",
    "OH": "United States", "Ohio": "United States",
    "ME": "United States", "Maine": "United States",
    "NH": "United States", "New Hampshire": "United States",
    "MA": "United States", "Massachusetts": "United States",
    "CT": "United States", "Connecticut": "United States",
    "MN": "United States", "Minnesota": "United States",
    "MI": "United States", "Michigan": "United States",
    "IL": "United States", "Illinois": "United States",
    "IN": "United States", "Indiana": "United States",
    "KY": "United States", "Kentucky": "United States",
    "GA": "United States", "Georgia": "United States",
    "AL": "United States", "Alabama": "United States",
    "MS": "United States", "Mississippi": "United States",
    "LA": "United States", "Louisiana": "United States",
    "FL": "United States", "Florida": "United States",
    "SD": "United States", "South Dakota": "United States",
    "ND": "United States", "North Dakota": "United States",
    "NE": "United States", "Nebraska": "United States",
    "IA": "United States", "Iowa": "United States",
    "WI": "United States", "Wisconsin": "United States",
    "WV": "United States", "West Virginia": "United States",
    "MD": "United States", "Maryland": "United States",
    "DE": "United States", "Delaware": "United States",
    "VT": "United States", "Vermont": "United States",
    "RI": "United States", "Rhode Island": "United States",
    "MX": "Mexico", "B.C., MX": "Mexico", "Baja California, MX": "Mexico",
    "PR": "Puerto Rico", "Puerto Rico region": "Puerto Rico",
    "U.S. Virgin Islands": "US Virgin Islands", "Virgin Islands region": "US Virgin Islands",
    "BC": "Canada", "Yukon, Canada": "Canada", "Canada region": "Canada",
    "New Zealand region": "New Zealand",
    "Kermadec Islands region": "New Zealand (Kermadec)",
    "Fiji region": "Fiji",
    "Tonga region": "Tonga",
    "Vanuatu region": "Vanuatu",
    "Japan region": "Japan",
    "Kuril Islands": "Russia (Kuril Islands)",
    "South Sandwich Islands region": "South Sandwich Islands",
}


def apply_quality_gates(spark, records: list, window_start_iso: str, window_end_iso: str, run_id: str):
    """Menerapkan schema enforcement, profiling null, quality gate & quarantine."""
    df_raw = spark.createDataFrame(records, schema=RAW_SCHEMA)
    raw_count = df_raw.count()

    null_exprs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in df_raw.columns]
    null_row = df_raw.agg(*null_exprs).collect()[0].asDict()
    null_profile = sorted(
        [(col, int(cnt), round((cnt / raw_count) * 100, 2) if raw_count else 0.0) for col, cnt in null_row.items()],
        key=lambda x: x[1],
        reverse=True,
    )

    start_ts = F.to_timestamp(F.lit(window_start_iso))
    end_ts = F.to_timestamp(F.lit(window_end_iso))

    reasons_array = F.array_compact(F.array(
        F.when(F.col("id").isNull() | (F.trim(F.col("id")) == ""), F.lit("MISSING_ID")),
        F.when(F.col("magnitude").isNull() | (F.col("magnitude") < 0.0), F.lit("NULL_OR_NEGATIVE_MAGNITUDE")),
        F.when(
            F.col("latitude").isNull() | F.col("longitude").isNull()
            | (~F.col("latitude").between(-90.0, 90.0))
            | (~F.col("longitude").between(-180.0, 180.0)),
            F.lit("INVALID_COORDINATES"),
        ),
        F.when(F.col("depth_km").isNull() | (F.col("depth_km") < 0.0), F.lit("NULL_OR_NEGATIVE_DEPTH")),
        F.when(
            F.col("event_time").isNull() | (F.col("event_time") < start_ts) | (F.col("event_time") > end_ts),
            F.lit("OUT_OF_WINDOW_TIMESTAMP"),
        ),
    ))

    df_tagged = df_raw.withColumn("rejection_reason", F.concat_ws("; ", reasons_array))
    df_rejected_rules = df_tagged.filter(F.col("rejection_reason") != "")
    df_passed_rules = df_tagged.filter(F.col("rejection_reason") == "").drop("rejection_reason")

    dedup_win = Window.partitionBy("id").orderBy(
        F.col("updated_time").desc_nulls_last(),
        F.col("event_time").desc_nulls_last(),
    )
    df_ranked = df_passed_rules.withColumn("_rn", F.row_number().over(dedup_win))
    df_duplicates = (
        df_ranked.filter(F.col("_rn") > 1)
        .drop("_rn")
        .withColumn("rejection_reason", F.lit("DUPLICATE_EVENT_ID"))
    )
    df_valid = df_ranked.filter(F.col("_rn") == 1).drop("_rn")

    q_cols = [
        F.lit(run_id).alias("run_id"),
        F.col("id").alias("raw_id"),
        "magnitude", "place", "event_time", "longitude", "latitude", "depth_km",
        "event_type", "rejection_reason",
    ]
    df_quarantine = df_rejected_rules.select(*q_cols).unionByName(df_duplicates.select(*q_cols))

    return df_raw, df_valid, df_quarantine, {
        "raw_count": raw_count,
        "clean_count": df_valid.count(),
        "rejected_count": df_quarantine.count(),
        "duplicate_count": df_duplicates.count(),
        "null_profile": null_profile,
    }


def enrich_features(df_valid, run_id: str):
    """Feature engineering multidimensi menggunakan native Spark SQL expressions."""
    region_map_expr = F.create_map([F.lit(x) for x in chain(*REGION_NORMALIZATION_MAP.items())])
    place_clean = F.coalesce(F.nullif(F.trim(F.col("place")), F.lit("")), F.lit("Unknown"))
    raw_tail = F.when(
        F.instr(place_clean, ",") > 0,
        F.trim(F.element_at(F.split(place_clean, ","), -1)),
    ).otherwise(
        F.trim(F.regexp_replace(place_clean, r"(?i)\s+region$", ""))
    )

    bbox_fallback = (
        F.when((F.col("latitude").between(-11.0, 6.0)) & (F.col("longitude").between(95.0, 141.0)), F.lit("Indonesia"))
        .when((F.col("latitude").between(24.0, 46.0)) & (F.col("longitude").between(123.0, 146.0)), F.lit("Japan"))
        .when((F.col("latitude").between(24.0, 50.0)) & (F.col("longitude").between(-125.0, -66.0)), F.lit("United States"))
        .when((F.col("latitude").between(51.0, 72.0)) & (F.col("longitude").between(-179.0, -130.0)), F.lit("United States"))
        .when((F.col("longitude").between(-180.0, -70.0)) | (F.col("longitude") >= 140.0), F.lit("Pacific Ocean"))
        .when(F.col("longitude").between(-70.0, 20.0), F.lit("Atlantic Ocean"))
        .otherwise(F.lit("Indian Ocean / Other"))
    )

    mapped_region = F.coalesce(region_map_expr[raw_tail], region_map_expr[place_clean])
    ocean_region = (
        F.when(F.lower(place_clean).contains("mid-atlantic"), F.lit("Atlantic Ocean"))
        .when(F.lower(place_clean).contains("pacific"), F.lit("Pacific Ocean"))
        .when(F.lower(place_clean).contains("indian ridge") | F.lower(place_clean).contains("indian ocean"), F.lit("Indian Ocean"))
        .when(F.lower(place_clean).contains("alaska") | F.lower(place_clean).contains("california") | F.lower(place_clean).contains("hawaii"), F.lit("United States"))
        .when(F.lower(place_clean).contains("puerto rico"), F.lit("Puerto Rico"))
        .when(F.lower(place_clean).contains("indonesia") | F.lower(place_clean).contains("banda sea") | F.lower(place_clean).contains("molucca"), F.lit("Indonesia"))
        .when(F.lower(place_clean).contains("japan") | F.lower(place_clean).contains("ryukyu"), F.lit("Japan"))
        .when(F.lower(place_clean).contains("philippines") | F.lower(place_clean).contains("mindanao"), F.lit("Philippines"))
        .when(F.lower(place_clean).contains("chile"), F.lit("Chile"))
        .when(F.lower(place_clean).contains("mexico"), F.lit("Mexico"))
        .when(F.lower(place_clean).contains("canada"), F.lit("Canada"))
        .when(F.lower(place_clean).contains("russia") | F.lower(place_clean).contains("kamchatka"), F.lit("Russia"))
        .when(F.lower(place_clean).contains("new zealand") | F.lower(place_clean).contains("kermadec"), F.lit("New Zealand"))
        .when(F.lower(place_clean).contains("papua new guinea"), F.lit("Papua New Guinea"))
    )

    country_region_expr = F.when(place_clean == "Unknown", bbox_fallback).otherwise(
        F.coalesce(mapped_region, ocean_region, raw_tail, bbox_fallback)
    )

    return (
        df_valid
        .withColumn("place", place_clean)
        .withColumn("alert", F.coalesce(F.lower(F.trim(F.col("alert"))), F.lit("none")))
        .withColumn("tsunami", F.coalesce(F.col("tsunami"), F.lit(0)))
        .withColumn("significance", F.coalesce(F.col("significance"), F.lit(0)))
        .withColumn("event_type", F.coalesce(F.lower(F.trim(F.col("event_type"))), F.lit("earthquake")))
        .withColumn(
            "magnitude_category",
            F.when(F.col("magnitude") < 3.0, F.lit("Minor"))
            .when(F.col("magnitude") < 4.0, F.lit("Light"))
            .when(F.col("magnitude") < 5.0, F.lit("Moderate"))
            .otherwise(F.lit("Strong")),
        )
        .withColumn(
            "depth_category",
            F.when(F.col("depth_km") < 70.0, F.lit("Shallow"))
            .when(F.col("depth_km") <= 300.0, F.lit("Intermediate"))
            .otherwise(F.lit("Deep")),
        )
        .withColumn("event_date_utc", F.to_date(F.col("event_time")))
        .withColumn("event_hour_utc", F.hour(F.col("event_time")).cast("int"))
        .withColumn("event_day_of_week", F.date_format(F.col("event_time"), "EEEE"))
        .withColumn("event_day_num", F.dayofweek(F.col("event_time")).cast("int"))
        .withColumn("region_raw", raw_tail)
        .withColumn("country_region", country_region_expr)
        .withColumn("ingested_run_id", F.lit(run_id))
    )


def build_summary_tables(df_clean):
    """Membentuk 5 tabel agregasi multidimensi di PySpark."""
    return {
        "magnitude": (
            df_clean.groupBy("magnitude_category")
            .agg(
                F.count("*").alias("total_events"),
                F.round(F.avg("magnitude"), 2).alias("average_magnitude"),
                F.round(F.max("magnitude"), 2).alias("maximum_magnitude"),
                F.round(F.avg("depth_km"), 2).alias("average_depth_km"),
                F.sum("tsunami").cast("int").alias("tsunami_events"),
                F.round(F.avg("significance"), 2).alias("average_significance"),
            )
            .orderBy(F.desc("total_events"))
        ),
        "depth": (
            df_clean.groupBy("depth_category")
            .agg(
                F.count("*").alias("total_events"),
                F.round(F.avg("magnitude"), 2).alias("average_magnitude"),
                F.round(F.max("magnitude"), 2).alias("maximum_magnitude"),
                F.round(F.avg("depth_km"), 2).alias("average_depth_km"),
                F.sum("tsunami").cast("int").alias("tsunami_events"),
                F.round(F.avg("significance"), 2).alias("average_significance"),
            )
            .orderBy(F.desc("total_events"))
        ),
        "daily": (
            df_clean.groupBy("event_date_utc")
            .agg(
                F.count("*").alias("total_events"),
                F.round(F.avg("magnitude"), 2).alias("average_magnitude"),
                F.round(F.max("magnitude"), 2).alias("maximum_magnitude"),
                F.round(F.avg("depth_km"), 2).alias("average_depth_km"),
                F.sum(F.when(F.col("depth_category") == "Shallow", 1).otherwise(0)).cast("int").alias("shallow_events"),
                F.sum("tsunami").cast("int").alias("tsunami_events"),
            )
            .orderBy("event_date_utc")
        ),
        "hourly": (
            df_clean.groupBy("event_hour_utc")
            .agg(
                F.count("*").alias("total_events"),
                F.round(F.avg("magnitude"), 2).alias("average_magnitude"),
                F.round(F.max("magnitude"), 2).alias("maximum_magnitude"),
                F.round(F.avg("depth_km"), 2).alias("average_depth_km"),
            )
            .orderBy("event_hour_utc")
        ),
        "region": (
            df_clean.groupBy("country_region")
            .agg(
                F.count("*").alias("total_events"),
                F.round(F.avg("magnitude"), 2).alias("average_magnitude"),
                F.round(F.max("magnitude"), 2).alias("maximum_magnitude"),
                F.round(F.avg("depth_km"), 2).alias("average_depth_km"),
                F.sum(F.when(F.col("depth_category") == "Shallow", 1).otherwise(0)).cast("int").alias("shallow_events"),
                F.sum("tsunami").cast("int").alias("tsunami_events"),
                F.round(F.avg("significance"), 2).alias("average_significance"),
            )
            .orderBy(F.desc("total_events"))
        ),
    }
