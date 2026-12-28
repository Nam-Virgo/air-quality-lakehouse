
# ============================================================
# Open-Meteo Bronze - Incremental Load
# ============================================================

import time
import random
import requests

from datetime import datetime, timezone, timedelta, date
from zoneinfo import ZoneInfo

from delta.tables import DeltaTable
from pyspark.sql import functions as F

# Import config, location list, schema and Spark session
# from the existing Initial Load script.
from bronze_open_meteo_initial import (
    LOCATIONS,
    HOURLY_VARIABLES,
    MODEL,
    BRONZE_PATH,
    API_URL,
    BRONZE_SCHEMA,
    spark,
)

# ============================================================
# 1. CONFIG
# ============================================================

OVERLAP_DAYS = 7

# Gom dữ liệu từ nhiều yêu cầu rồi mới ghi Delta.
MERGE_BATCH_ROWS = 100_000
MAX_RETRIES = 5
RETRY_DELAY_SECONDS = 3
MAX_WINDOW_DAYS = 365

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")

# Match the Initial Load: use GMT/UTC hourly data.
TIMEZONE = "GMT"

# ============================================================
# 2. TIME FUNCTIONS
# ============================================================

def iso_utc(value):
    """Convert aware datetime to ISO UTC string."""
    return (
        value.astimezone(timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


def get_cutoff_utc():
    """
    Cutoff = midnight at the start of today in Vietnam.
    Data must be strictly earlier than this timestamp.
    """
    today_vn = datetime.now(VN_TZ).date()

    cutoff_vn = datetime.combine(
        today_vn,
        datetime.min.time(),
        tzinfo=VN_TZ,
    )

    return cutoff_vn.astimezone(timezone.utc)


def parse_time_utc(value):
    """
    Initial Load stores time_utc as strings like:
    2026-10-22 16:00

    Interpret these strings as UTC.
    """
    if isinstance(value, datetime):
        parsed = value
    else:
        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)

    return parsed.astimezone(timezone.utc)


def split_date_windows(start_date, end_date):
    """
    Split inclusive date range into non-overlapping windows.
    Each window is at most MAX_WINDOW_DAYS.
    """
    current = start_date
    windows = []

    while current <= end_date:
        window_end = min(
            current + timedelta(days=MAX_WINDOW_DAYS - 1),
            end_date,
        )

        windows.append((current, window_end))
        current = window_end + timedelta(days=1)

    return windows


# ============================================================
# 3. GET LAST TIMESTAMP FOR EACH LOCATION
# ============================================================

def read_watermarks():
    started = time.perf_counter()
    rows = (
        spark.read.format("delta").load(BRONZE_PATH)
        .groupBy("location_key").agg(F.max("time_utc").alias("max_time"))
        .collect()
    )
    print(f"Đọc mốc Bronze: {time.perf_counter() - started:.1f} giây", flush=True)
    return {row["location_key"]: row["max_time"] for row in rows}


def get_location_start(location, watermarks):
    value = watermarks.get(location["location_key"])
    if value is None:
        return date.fromisoformat("2024-01-29")
    return (parse_time_utc(value) - timedelta(days=OVERLAP_DAYS)).date()


# ============================================================
# 4. REQUEST OPEN-METEO
# ============================================================

def request_weather(location, date_from, date_to):
    """
    Request hourly historical weather for one location/window.

    No page parameter is needed. Hourly values are returned
    as arrays in one JSON response.
    """
    params = {
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "start_date": date_from.isoformat(),
        "end_date": date_to.isoformat(),
        "hourly": ",".join(HOURLY_VARIABLES),
        "timezone": TIMEZONE,
        "models": MODEL,
        "wind_speed_unit": "ms",
    }

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = requests.get(
                API_URL,
                params=params,
                timeout=120,
            )

            if response.status_code == 200:
                data = response.json()

                # Open-Meteo may return an API error in JSON.
                if "error" in data and data["error"]:
                    reason = data.get(
                        "reason",
                        "Unknown Open-Meteo API error",
                    )
                    raise RuntimeError(
                        f"Open-Meteo API error: {reason}"
                    )

                if "hourly" not in data:
                    raise RuntimeError(
                        "Response has no 'hourly' field"
                    )

                return data

            # Retry rate limits and temporary server errors.
            if (
                response.status_code == 429
                or response.status_code >= 500
            ):
                retry_after = response.headers.get("Retry-After")

                if retry_after:
                    try:
                        wait_seconds = float(retry_after)
                    except ValueError:
                        wait_seconds = (
                            RETRY_DELAY_SECONDS * (2 ** (attempt - 1))
                        )
                else:
                    wait_seconds = (
                        RETRY_DELAY_SECONDS * (2 ** (attempt - 1))
                    )

                wait_seconds = min(wait_seconds, 120)
                wait_seconds += random.uniform(0, 1)

                print(
                    f"HTTP {response.status_code} | "
                    f"Retry {attempt}/{MAX_RETRIES} "
                    f"in {wait_seconds:.1f}s"
                )

                if attempt < MAX_RETRIES:
                    time.sleep(wait_seconds)
                    continue

                response.raise_for_status()

            # Non-transient HTTP errors should fail immediately.
            response.raise_for_status()

        except (requests.ConnectionError, requests.Timeout) as exc:
            wait_seconds = min(
                RETRY_DELAY_SECONDS * (2 ** (attempt - 1)),
                120,
            ) + random.uniform(0, 1)

            print(
                f"Connection/timeout error: {exc} | "
                f"Retry {attempt}/{MAX_RETRIES} "
                f"in {wait_seconds:.1f}s"
            )

            if attempt < MAX_RETRIES:
                time.sleep(wait_seconds)
                continue

            raise

    raise RuntimeError(
        f"Open-Meteo request failed after {MAX_RETRIES} attempts"
    )


# ============================================================
# 5. TRANSFORM JSON ARRAYS INTO ROWS
# ============================================================

def transform_response(location, data, cutoff_utc):
    """
    Convert hourly JSON arrays into one row per timestamp.

    Filter timestamps at or after the Vietnam-midnight cutoff.
    """
    hourly = data.get("hourly", {})
    times = hourly.get("time", [])

    if not times:
        return []

    rows = []
    ingested_at = (
        datetime.now(timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )

    for index, time_value in enumerate(times):
        # API timezone=GMT, so these timestamps are UTC.
        time_datetime = datetime.fromisoformat(
            time_value
        ).replace(tzinfo=timezone.utc)

        # Avoid storing any timestamp at or after cutoff.
        if time_datetime >= cutoff_utc:
            continue

        row = {
            "location_key": location["location_key"],
            "location_name": location["location_name"],
            "location_type": location["location_type"],
            "latitude": location["latitude"],
            "longitude": location["longitude"],
            "time_utc": time_datetime.strftime("%Y-%m-%dT%H:%M"),
            "model": MODEL,
            "ingested_at_utc": ingested_at,
            "source": "open_meteo_historical_weather",
        }

        for variable in HOURLY_VARIABLES:
            values = hourly.get(variable, [])

            if index >= len(values) or values[index] is None:
                row[variable] = None
            else:
                row[variable] = float(values[index])

        rows.append(row)

    return rows


# ============================================================
# 6. MERGE INTO BRONZE
# ============================================================

def merge_to_bronze(rows):
    started = time.perf_counter()
    # Nếu hai trang hoặc cửa sổ trả cùng khóa, giữ bản tải sau cùng.
    unique_rows = {}
    for row in rows:
        key = (row["location_key"], row["time_utc"])
        if None in key:
            raise ValueError("Dữ liệu API thiếu khóa Bronze.")
        unique_rows[key] = row

    df = spark.createDataFrame(list(unique_rows.values()), schema=BRONZE_SCHEMA).coalesce(1)
    # Không ghi lại bản ghi nếu chỉ có thời điểm ingest thay đổi.
    changed = " OR ".join(
        f"NOT (target.`{name}` <=> source.`{name}`)"
        for name in df.columns
        if name not in ("location_key", "time_utc", "ingested_at_utc")
    )
    (
        DeltaTable.forPath(spark, BRONZE_PATH).alias("target")
        .merge(
            df.alias("source"),
            "target.location_key = source.location_key AND target.time_utc = source.time_utc",
        )
        .whenMatchedUpdateAll(condition=changed)
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(
        f"MERGE | số dòng đầu vào: {len(rows):,} | "
        f"số khóa: {len(unique_rows):,} | {time.perf_counter() - started:.1f} giây",
        flush=True,
    )


# ============================================================
# 7. PROCESS ONE LOCATION
# ============================================================

def process_location(location, cutoff_utc, watermarks):
    start_date = get_location_start(location, watermarks)
    # API nhận ngày UTC; transform_response lọc lại theo đúng giờ cutoff.
    end_date = cutoff_utc.date()
    if start_date > end_date:
        return

    for date_from, date_to in split_date_windows(start_date, end_date):
        started = time.perf_counter()
        data = request_weather(location, date_from, date_to)
        rows = transform_response(location, data, cutoff_utc)
        print(
            f"API | {date_from} → {date_to} | {len(rows):,} dòng | "
            f"{time.perf_counter() - started:.1f} giây",
            flush=True,
        )
        yield rows
        # Giữ khoảng nghỉ giữa các lần gọi API.
        time.sleep(0.5)


# ============================================================
# 8. MAIN
# ============================================================

def main():
    started = time.perf_counter()
    if not DeltaTable.isDeltaTable(spark, BRONZE_PATH):
        raise RuntimeError("Chưa có bảng Bronze. Chạy initial trước.")

    cutoff_utc = get_cutoff_utc()
    print("Điểm cắt UTC (không bao gồm):", iso_utc(cutoff_utc), flush=True)
    print("Điểm cắt giờ Việt Nam:", cutoff_utc.astimezone(VN_TZ).isoformat(), flush=True)
    watermarks = read_watermarks()
    buffer_rows = []
    total_rows = 0
    merge_count = 0

    for index, location in enumerate(LOCATIONS, start=1):
        print(f"\n[{index}/{len(LOCATIONS)}] {location['location_name']}", flush=True)
        for rows in process_location(location, cutoff_utc, watermarks):
            buffer_rows.extend(rows)
            total_rows += len(rows)
            if len(buffer_rows) >= MERGE_BATCH_ROWS:
                merge_to_bronze(buffer_rows)
                merge_count += 1
                buffer_rows.clear()

    if buffer_rows:
        merge_to_bronze(buffer_rows)
        merge_count += 1

    print("\nĐÃ HOÀN THÀNH BRONZE OPEN-METEO INCREMENTAL")
    print(f"Số dòng nhận: {total_rows:,}")
    print("Số lần MERGE:", merge_count)
    print(f"Tổng thời gian: {time.perf_counter() - started:.1f} giây")


if __name__ == "__main__":
    try:
        main()
    finally:
        spark.stop()
