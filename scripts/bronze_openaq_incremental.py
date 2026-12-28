# ============================================================
# OpenAQ Bronze - Incremental Load
# ============================================================

import os
import time
import requests

from datetime import datetime, timezone, timedelta, time as dt_time
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType,
)

from delta.tables import DeltaTable

# ============================================================
# 1. CONFIG
# ============================================================

OPENAQ_API_URL = "https://api.openaq.org/v3"

OPENAQ_API_KEY = os.getenv("OPENAQ_API_KEY")

if not OPENAQ_API_KEY:
    raise RuntimeError("OPENAQ_API_KEY is not set")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")

MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "admin")

MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "MinioAdmin123!")

BRONZE_PATH = os.getenv("BRONZE_OPENAQ_PATH", "s3a://air-quality/bronze/air_quality")

HEADERS = {"X-API-Key": OPENAQ_API_KEY}

PAGE_SIZE = 1000

# Lấy lại 7 ngày trước MAX timestamp
OVERLAP_DAYS = 7

# OpenAQ API có thể trả lỗi tạm thời
MAX_RETRIES = 5

# Delay cơ bản giữa các retry
RETRY_DELAY_SECONDS = 3

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")


# ============================================================
# 2. SELECTED SENSORS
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
# 3. BRONZE SCHEMA
# ============================================================

BRONZE_SCHEMA = StructType(
    [
        StructField("location_id", IntegerType(), False),
        StructField("sensor_id", IntegerType(), False),
        StructField("parameter", StringType(), False),
        StructField("unit", StringType(), True),
        StructField("datetime_from_utc", StringType(), False),
        StructField("datetime_from_local", StringType(), True),
        StructField("datetime_to_utc", StringType(), False),
        StructField("datetime_to_local", StringType(), True),
        StructField("value", DoubleType(), True),
        StructField("coverage_expected", DoubleType(), True),
        StructField("coverage_observed", DoubleType(), True),
        StructField("ingested_at_utc", StringType(), False),
        StructField("source", StringType(), False),
    ]
)


# ============================================================
# 4. SPARK
# ============================================================

spark = (
    SparkSession.builder.appName("OpenAQ Bronze Incremental")
    .master("spark://spark-master:7077")
    # Delta
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
    # MinIO / S3A
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# 5. TIME FUNCTIONS
# ============================================================


def parse_utc(value):
    """
    Chuyển ISO UTC string thành datetime có timezone UTC.
    """

    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def iso_utc(value):
    """
    Chuyển datetime thành ISO UTC dạng ...Z
    """

    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def get_cutoff_utc():
    """
    Cutoff = đầu ngày hôm nay theo giờ Việt Nam.

    Ví dụ:
    2026-10-01 00:00 +07
    =
    2026-09-30 17:00 UTC
    """

    today_vn = datetime.now(VN_TZ).date()

    cutoff_vn = datetime.combine(today_vn, dt_time.min, tzinfo=VN_TZ)

    return cutoff_vn.astimezone(timezone.utc)


# ============================================================
# 6. GET LAST TIMESTAMP FOR EACH SENSOR
# ============================================================


def get_sensor_start(sensor):
    """
    Lấy MAX timestamp hiện có trong Bronze.

    Sau đó lùi OVERLAP_DAYS ngày.

    Nếu sensor chưa có dữ liệu:
    dùng datetime_first.
    """

    sensor_id = sensor["sensor_id"]

    result = (
        spark.read.format("delta")
        .load(BRONZE_PATH)
        .filter(f"sensor_id = {sensor_id}")
        .selectExpr("max(datetime_from_utc) as max_datetime")
        .collect()[0]
    )

    max_datetime = result["max_datetime"]

    if max_datetime is None:
        return parse_utc(sensor["datetime_first"])

    max_datetime = parse_utc(max_datetime)

    start = max_datetime - timedelta(days=OVERLAP_DAYS)

    return start


# ============================================================
# 7. REQUEST OPENAQ
# ============================================================


def request_page(sensor_id, datetime_from, datetime_to, page):
    """
    Request một page từ OpenAQ /hours.
    """

    params = {
        "datetime_from": iso_utc(datetime_from),
        "datetime_to": iso_utc(datetime_to),
        "limit": PAGE_SIZE,
        "page": page,
    }

    for attempt in range(1, MAX_RETRIES + 1):

        try:

            response = requests.get(
                f"{OPENAQ_API_URL}/sensors/{sensor_id}/hours",
                headers=HEADERS,
                params=params,
                timeout=60,
            )

            # Thành công
            if response.status_code == 200:
                return response.json()

            # Rate limit
            if response.status_code == 429:

                wait_seconds = RETRY_DELAY_SECONDS * attempt

                print(
                    f"HTTP 429 | "
                    f"Retry {attempt}/{MAX_RETRIES} "
                    f"in {wait_seconds}s..."
                )

                time.sleep(wait_seconds)
                continue

            # Server error
            if response.status_code >= 500:

                wait_seconds = RETRY_DELAY_SECONDS * attempt

                print(
                    f"HTTP {response.status_code} | "
                    f"Retry {attempt}/{MAX_RETRIES} "
                    f"in {wait_seconds}s..."
                )

                time.sleep(wait_seconds)
                continue

            # Những lỗi khác
            response.raise_for_status()

        except requests.RequestException as e:

            print(
                f"Request failed: {e} | "
                f"Retry {attempt}/{MAX_RETRIES} "
                f"in {RETRY_DELAY_SECONDS * attempt}s..."
            )

            time.sleep(RETRY_DELAY_SECONDS * attempt)

    raise RuntimeError(f"OpenAQ request failed after " f"{MAX_RETRIES} retries")


# ============================================================
# 8. TRANSFORM API RESULT
# ============================================================


def transform_result(sensor, results, ingested_at):

    rows = []

    for item in results:

        period = item.get("period", {})

        datetime_from = period.get("datetimeFrom", {})

        datetime_to = period.get("datetimeTo", {})

        coverage = item.get("coverage", {})

        rows.append(
            {
                "location_id": sensor["location_id"],
                "sensor_id": sensor["sensor_id"],
                "parameter": sensor["parameter"],
                "unit": sensor.get("unit"),
                "datetime_from_utc": datetime_from.get("utc"),
                "datetime_from_local": datetime_from.get("local"),
                "datetime_to_utc": datetime_to.get("utc"),
                "datetime_to_local": datetime_to.get("local"),
                "value": item.get("value"),
                "coverage_expected": (
                    float(coverage.get("expectedCount"))
                    if coverage.get("expectedCount") is not None
                    else None
                ),
                "coverage_observed": (
                    float(coverage.get("observedCount"))
                    if coverage.get("observedCount") is not None
                    else None
                ),
                "ingested_at_utc": ingested_at,
                "source": "openaq_hours",
            }
        )

    return rows


# ============================================================
# 9. MERGE INTO BRONZE
# ============================================================


def merge_to_bronze(rows):

    if not rows:
        return 0

    df = spark.createDataFrame(rows, schema=BRONZE_SCHEMA)

    delta_table = DeltaTable.forPath(spark, BRONZE_PATH)

    (
        delta_table.alias("target")
        .merge(
            df.alias("source"),
            """
            target.sensor_id =
                source.sensor_id

            AND

            target.datetime_from_utc =
                source.datetime_from_utc
            """,
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    return len(rows)


# ============================================================
# 10. PROCESS ONE SENSOR
# ============================================================


def process_sensor(sensor, cutoff_utc):

    sensor_id = sensor["sensor_id"]

    start = get_sensor_start(sensor)

    # Không được vượt cutoff
    if start >= cutoff_utc:

        print(f"Sensor {sensor_id}: " f"nothing to update")

        return 0

    print()
    print("=" * 70)
    print(
        f"Sensor {sensor_id} | "
        f"Location {sensor['location_id']} | "
        f"{sensor['parameter']}"
    )

    print(f"MAX/Start: {iso_utc(start)}")

    print(f"Cutoff:    {iso_utc(cutoff_utc)}")

    print(f"Overlap:   {OVERLAP_DAYS} days")

    total_rows = 0

    current_start = start

    # OpenAQ /hours: chia window <= 1 năm
    max_window = timedelta(days=365)

    while current_start < cutoff_utc:

        current_end = min(current_start + max_window, cutoff_utc)

        print()
        print(f"Window: " f"{iso_utc(current_start)} " f"-> " f"{iso_utc(current_end)}")

        page = 1

        while True:

            print(f"Page {page}...", end=" ")

            data = request_page(sensor_id, current_start, current_end, page)

            results = data.get("results", [])

            print(f"{len(results)} rows")

            if not results:
                break

            ingested_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

            rows = transform_result(sensor, results, ingested_at)

            merged = merge_to_bronze(rows)

            total_rows += merged

            # Quan trọng:
            # KHÔNG dùng found vì OpenAQ có thể trả ">1000"
            if len(results) < PAGE_SIZE:
                break

            page += 1

        current_start = current_end

    print(f"Sensor {sensor_id} completed: " f"{total_rows} rows processed")

    return total_rows


# ============================================================
# 11. MAIN
# ============================================================


def main():

    print("=" * 70)
    print("OPENAQ BRONZE - INCREMENTAL LOAD")
    print("=" * 70)

    print(f"Sensors: {len(SENSORS)}")

    cutoff_utc = get_cutoff_utc()

    print(f"Cutoff UTC: " f"{iso_utc(cutoff_utc)}")

    cutoff_vn = cutoff_utc.astimezone(VN_TZ)

    print(f"Cutoff VN:  " f"{cutoff_vn.isoformat()}")

    total_processed = 0

    for index, sensor in enumerate(SENSORS, start=1):

        print()
        print(f"[{index}/{len(SENSORS)}]")

        try:

            processed = process_sensor(sensor, cutoff_utc)

            total_processed += processed

        except Exception as e:

            print(f"ERROR sensor " f"{sensor['sensor_id']}: " f"{e}")

            raise

    print()
    print("=" * 70)
    print("INCREMENTAL LOAD COMPLETED")
    print(f"Rows processed: {total_processed}")
    print("=" * 70)


# ============================================================
# 12. RUN
# ============================================================

if __name__ == "__main__":
    main()
