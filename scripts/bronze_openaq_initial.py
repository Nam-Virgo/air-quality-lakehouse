import os
import time
import requests

from datetime import datetime, timedelta, timezone, time as dt_time
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType,
)

# ============================================================
# CONFIG
# ============================================================

OPENAQ_API_URL = "https://api.openaq.org/v3"

OPENAQ_API_KEY = os.getenv("OPENAQ_API_KEY")

if not OPENAQ_API_KEY:
    raise RuntimeError("OPENAQ_API_KEY is not set.")


# ------------------------------------------------------------
# MinIO
# ------------------------------------------------------------

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")

MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "admin")

MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "MinioAdmin123!")

BRONZE_PATH = os.getenv("BRONZE_OPENAQ_PATH", "s3a://air-quality/bronze/air_quality")


# ------------------------------------------------------------
# OpenAQ
# ------------------------------------------------------------

HEADERS = {"X-API-Key": OPENAQ_API_KEY}

PAGE_SIZE = 1000


# ============================================================
# SENSOR INVENTORY
# ============================================================

SENSORS = [
    # ========================================================
    # Location 2161292
    # ========================================================
    {
        "location_id": 2161292,
        "sensor_id": 7771973,
        "parameter": "so2",
        "unit": "µg/m³",
        "datetime_first": "2024-01-29T16:00:00Z",
    },
    {
        "location_id": 2161292,
        "sensor_id": 7772024,
        "parameter": "co",
        "unit": "µg/m³",
        "datetime_first": "2024-01-29T16:00:00Z",
    },
    {
        "location_id": 2161292,
        "sensor_id": 7772022,
        "parameter": "o3",
        "unit": "µg/m³",
        "datetime_first": "2024-01-29T16:00:00Z",
    },
    {
        "location_id": 2161292,
        "sensor_id": 7772032,
        "parameter": "pm25",
        "unit": "µg/m³",
        "datetime_first": "2024-01-29T16:00:00Z",
    },
    {
        "location_id": 2161292,
        "sensor_id": 7772048,
        "parameter": "pm10",
        "unit": "µg/m³",
        "datetime_first": "2024-01-29T16:00:00Z",
    },
    {
        "location_id": 2161292,
        "sensor_id": 7888636,
        "parameter": "no2",
        "unit": "µg/m³",
        "datetime_first": "2024-02-19T03:00:00Z",
    },
    # ========================================================
    # Location 2161306
    # ========================================================
    {
        "location_id": 2161306,
        "sensor_id": 7771995,
        "parameter": "co",
        "unit": "µg/m³",
        "datetime_first": "2024-01-29T16:00:00Z",
    },
    {
        "location_id": 2161306,
        "sensor_id": 7772047,
        "parameter": "so2",
        "unit": "µg/m³",
        "datetime_first": "2024-01-29T16:00:00Z",
    },
    {
        "location_id": 2161306,
        "sensor_id": 7772055,
        "parameter": "pm10",
        "unit": "µg/m³",
        "datetime_first": "2024-01-29T16:00:00Z",
    },
    {
        "location_id": 2161306,
        "sensor_id": 7772087,
        "parameter": "pm25",
        "unit": "µg/m³",
        "datetime_first": "2024-01-29T16:00:00Z",
    },
    {
        "location_id": 2161306,
        "sensor_id": 7772097,
        "parameter": "o3",
        "unit": "µg/m³",
        "datetime_first": "2024-01-29T16:00:00Z",
    },
    {
        "location_id": 2161306,
        "sensor_id": 7772100,
        "parameter": "no2",
        "unit": "µg/m³",
        "datetime_first": "2024-01-29T16:00:00Z",
    },
    # ========================================================
    # Location 3276359
    # ========================================================
    {
        "location_id": 3276359,
        "sensor_id": 11357424,
        "parameter": "pm25",
        "unit": "µg/m³",
        "datetime_first": "2024-11-19T11:00:00Z",
    },
    {
        "location_id": 3276359,
        "sensor_id": 11357395,
        "parameter": "pm10",
        "unit": "µg/m³",
        "datetime_first": "2024-11-19T11:00:00Z",
    },
    # ========================================================
    # Location 4946812
    # ========================================================
    {
        "location_id": 4946812,
        "sensor_id": 13502163,
        "parameter": "co",
        "unit": "µg/m³",
        "datetime_first": "2025-07-03T15:40:00Z",
    },
    {
        "location_id": 4946812,
        "sensor_id": 13502151,
        "parameter": "pm25",
        "unit": "µg/m³",
        "datetime_first": "2025-07-03T15:40:00Z",
    },
    {
        "location_id": 4946812,
        "sensor_id": 13502153,
        "parameter": "pm10",
        "unit": "µg/m³",
        "datetime_first": "2025-07-03T15:40:00Z",
    },
    {
        "location_id": 4946812,
        "sensor_id": 13502162,
        "parameter": "no2",
        "unit": "µg/m³",
        "datetime_first": "2025-07-03T15:40:00Z",
    },
    {
        "location_id": 4946812,
        "sensor_id": 13502157,
        "parameter": "so2",
        "unit": "µg/m³",
        "datetime_first": "2025-07-03T15:40:00Z",
    },
    {
        "location_id": 4946812,
        "sensor_id": 13502148,
        "parameter": "o3",
        "unit": "µg/m³",
        "datetime_first": "2025-07-03T15:40:00Z",
    },
    # ========================================================
    # Location 4946813
    # ========================================================
    {
        "location_id": 4946813,
        "sensor_id": 13502155,
        "parameter": "no2",
        "unit": "µg/m³",
        "datetime_first": "2025-07-03T15:40:00Z",
    },
    {
        "location_id": 4946813,
        "sensor_id": 13502156,
        "parameter": "co",
        "unit": "µg/m³",
        "datetime_first": "2025-07-03T15:40:00Z",
    },
    {
        "location_id": 4946813,
        "sensor_id": 13502154,
        "parameter": "pm25",
        "unit": "µg/m³",
        "datetime_first": "2025-07-03T15:40:00Z",
    },
    {
        "location_id": 4946813,
        "sensor_id": 13502152,
        "parameter": "pm10",
        "unit": "µg/m³",
        "datetime_first": "2025-07-03T15:40:00Z",
    },
    {
        "location_id": 4946813,
        "sensor_id": 13502164,
        "parameter": "so2",
        "unit": "µg/m³",
        "datetime_first": "2025-07-03T15:40:00Z",
    },
    {
        "location_id": 4946813,
        "sensor_id": 13502149,
        "parameter": "o3",
        "unit": "µg/m³",
        "datetime_first": "2025-07-03T15:55:00Z",
    },
    # ========================================================
    # Location 6123215
    # ========================================================
    {
        "location_id": 6123215,
        "sensor_id": 14581375,
        "parameter": "pm25",
        "unit": "µg/m³",
        "datetime_first": "2025-11-08T06:00:00Z",
    },
]


# ============================================================
# SPARK
# ============================================================

spark = (
    SparkSession.builder.appName("OpenAQ-Bronze-Initial-Load")
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# BRONZE SCHEMA
# ============================================================
#
# IMPORTANT:
#
# Bronze keeps OpenAQ timestamp strings as STRING.
#
# No:
#   - timestamp conversion
#   - timezone normalization
#   - coverage_percent calculation
#   - data quality validation
#
# Those belong to Silver.
#
# ============================================================

schema = StructType(
    [
        StructField("location_id", IntegerType(), False),
        StructField("sensor_id", IntegerType(), False),
        StructField("parameter", StringType(), False),
        StructField("unit", StringType(), True),
        # --------------------------------------------------------
        # OpenAQ source timestamps
        # --------------------------------------------------------
        StructField("datetime_from_utc", StringType(), False),
        StructField("datetime_from_local", StringType(), True),
        StructField("datetime_to_utc", StringType(), False),
        StructField("datetime_to_local", StringType(), True),
        # --------------------------------------------------------
        # OpenAQ source measurement
        # --------------------------------------------------------
        StructField("value", DoubleType(), True),
        # --------------------------------------------------------
        # OpenAQ source coverage
        # --------------------------------------------------------
        StructField("coverage_expected", DoubleType(), True),
        StructField("coverage_observed", DoubleType(), True),
        # --------------------------------------------------------
        # Pipeline metadata
        # --------------------------------------------------------
        StructField("ingested_at_utc", StringType(), False),
        StructField("source", StringType(), False),
    ]
)


# ============================================================
# API WINDOW HELPERS
# ============================================================
#
# These functions DO NOT transform Bronze data.
#
# They only help the extractor calculate API request windows.
#
# ============================================================


def parse_utc(value):
    """
    Convert datetime string to Python datetime.

    Used ONLY for calculating API request windows.
    It is NOT used to transform data written to Bronze.
    """

    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def iso_utc(value):
    """
    Convert Python datetime back to API datetime string.

    Used ONLY for API request parameters.
    """

    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ============================================================
# API REQUEST
# ============================================================


def request_page(sensor_id, datetime_from, datetime_to, page):
    """
    Request one page from OpenAQ /hours.
    """

    url = f"{OPENAQ_API_URL}" f"/sensors/{sensor_id}/hours"

    params = {
        "datetime_from": datetime_from,
        "datetime_to": datetime_to,
        "limit": PAGE_SIZE,
        "page": page,
    }

    max_retry = 5

    for attempt in range(max_retry):

        try:

            response = requests.get(url, headers=HEADERS, params=params, timeout=60)

            # ------------------------------------------------
            # Rate limit
            # ------------------------------------------------

            if response.status_code == 429:

                wait_seconds = min(60, 5 * (attempt + 1))

                print(f"      Rate limited. " f"Waiting {wait_seconds}s...")

                time.sleep(wait_seconds)

                continue

            # ------------------------------------------------
            # Other HTTP errors
            # ------------------------------------------------

            response.raise_for_status()

            return response.json()

        except requests.RequestException as e:

            if attempt == max_retry - 1:
                raise

            wait_seconds = 3 * (attempt + 1)

            print(f"      Request failed: {e}")

            print(f"      Retry in " f"{wait_seconds}s...")

            time.sleep(wait_seconds)

    return None


# ============================================================
# TRANSFORM API RESPONSE TO BRONZE RECORD
# ============================================================
#
# This is intentionally MINIMAL transformation.
#
# We only flatten the nested OpenAQ JSON structure into
# columns required by the Bronze table.
#
# We do NOT:
#   - convert timestamp to TimestampType
#   - normalize timezone
#   - calculate coverage percentage
#   - remove invalid values
#   - remove duplicates
#
# ============================================================


def transform_result(sensor, result):

    period = result.get("period", {})

    datetime_from = period.get("datetimeFrom", {})

    datetime_to = period.get("datetimeTo", {})

    coverage = result.get("coverage", {})

    value = result.get("value")

    expected = coverage.get("expectedCount")

    observed = coverage.get("observedCount")

    # --------------------------------------------------------
    # IMPORTANT:
    #
    # datetime values remain exactly as returned by OpenAQ.
    # --------------------------------------------------------

    return {
        "location_id": int(sensor["location_id"]),
        "sensor_id": int(sensor["sensor_id"]),
        "parameter": sensor["parameter"],
        "unit": sensor["unit"],
        # ----------------------------------------------------
        # Keep OpenAQ timestamp strings
        # ----------------------------------------------------
        "datetime_from_utc": datetime_from.get("utc"),
        "datetime_from_local": datetime_from.get("local"),
        "datetime_to_utc": datetime_to.get("utc"),
        "datetime_to_local": datetime_to.get("local"),
        # ----------------------------------------------------
        # Source values
        # ----------------------------------------------------
        "value": (float(value) if value is not None else None),
        "coverage_expected": (float(expected) if expected is not None else None),
        "coverage_observed": (float(observed) if observed is not None else None),
        # ----------------------------------------------------
        # Pipeline metadata
        # ----------------------------------------------------
        "ingested_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": "openaq_hours",
    }


# ============================================================
# WRITE BRONZE
# ============================================================


def write_rows(rows):

    if not rows:
        return

    df = spark.createDataFrame(rows, schema=schema)

    (
        df.write.format("delta")
        .mode("append")
        .partitionBy("location_id", "parameter")
        .save(BRONZE_PATH)
    )


# ============================================================
# LOAD ONE SENSOR
# ============================================================


def load_sensor(sensor):

    sensor_id = sensor["sensor_id"]

    # --------------------------------------------------------
    # datetime_first is used as the START of initial load.
    #
    # parse_utc() here is extractor logic only.
    # --------------------------------------------------------

    start = parse_utc(sensor["datetime_first"])

    VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")

    today_vn = datetime.now(VN_TZ).date()

    cutoff_vn = datetime.combine(
        today_vn,
        dt_time.min,
        tzinfo=VN_TZ,
    )

    cutoff_utc = cutoff_vn.astimezone(timezone.utc)

    total_rows = 0
    window_number = 0

    print()
    print("=" * 70)

    print(
        f"Sensor {sensor_id} | "
        f"Location {sensor['location_id']} | "
        f"{sensor['parameter']}"
    )

    print(f"From: {iso_utc(start)}")

    print(f"To:   {iso_utc(cutoff_utc)}")

    print("=" * 70)

    # --------------------------------------------------------
    # Process one-year windows
    # --------------------------------------------------------

    while start < cutoff_utc:

        window_number += 1

        end = min(start + timedelta(days=365), cutoff_utc)

        datetime_from = iso_utc(start)

        datetime_to = iso_utc(end)

        print()

        print(f"Window {window_number}: " f"{datetime_from} -> " f"{datetime_to}")

        page = 1
        window_rows = 0

        # ----------------------------------------------------
        # Pagination
        # ----------------------------------------------------

        while True:

            print(f"   Page {page}...", end=" ", flush=True)

            data = request_page(
                sensor_id=sensor_id,
                datetime_from=datetime_from,
                datetime_to=datetime_to,
                page=page,
            )

            results = data.get("results", [])

            meta = data.get("meta", {})

            found = meta.get("found")

            print(f"{len(results)} rows", end="")

            if found is not None:

                print(f" / found={found}")

            else:

                print()

            # ------------------------------------------------
            # No more data
            # ------------------------------------------------

            if not results:
                break

            rows = []

            for result in results:

                row = transform_result(sensor, result)

                rows.append(row)

            # ------------------------------------------------
            # Write immediately.
            #
            # We don't keep the entire historical dataset
            # in memory.
            # ------------------------------------------------

            write_rows(rows)

            row_count = len(rows)

            total_rows += row_count
            window_rows += row_count

            # ------------------------------------------------
            # Last page
            # ------------------------------------------------

            if len(results) < PAGE_SIZE:
                break

            page += 1

        print(f"   Window total: " f"{window_rows:,} rows")

        # ----------------------------------------------------
        # Next one-year window
        # ----------------------------------------------------

        start = end

    print()

    print(f"Sensor {sensor_id} completed: " f"{total_rows:,} rows")

    return total_rows


# ============================================================
# MAIN
# ============================================================


def main():

    print()
    print("=" * 70)
    print("OpenAQ Bronze Initial Load")
    print("=" * 70)

    print(f"Bronze path: " f"{BRONZE_PATH}")

    print(f"Sensors: " f"{len(SENSORS)}")

    print("=" * 70)

    grand_total = 0

    for index, sensor in enumerate(SENSORS, start=1):

        print()
        print(f"[{index}/{len(SENSORS)}]")

        try:

            count = load_sensor(sensor)

            grand_total += count

        except Exception as e:

            print()
            print(f"ERROR sensor " f"{sensor['sensor_id']}:")

            print(e)

            print("Stopping initial load.")

            raise

    print()
    print("=" * 70)
    print("INITIAL LOAD COMPLETED")

    print(f"Total rows: " f"{grand_total:,}")

    print("=" * 70)


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":

    try:

        main()

    finally:

        spark.stop()
