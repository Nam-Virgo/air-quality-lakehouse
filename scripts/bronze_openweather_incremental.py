
# ============================================================
# OpenWeather Bronze - Incremental Load
# ============================================================

import os
import time
import random
import requests
from collections import defaultdict

from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F
from delta.tables import DeltaTable

# Import config, schema, locations and Spark session
# from the existing Initial Load script.
from bronze_openweather_initial import (
    LOCATIONS,
    BRONZE_PATH,
    API_URL,
    BRONZE_SCHEMA,
    START_UTC,
    spark,
)

# ============================================================
# 1. CONFIG
# ============================================================

API_KEY = os.getenv("OPENWEATHER_API_KEY")

if not API_KEY:
    raise ValueError(
        "Chua co OPENWEATHER_API_KEY trong environment."
    )

OVERLAP_DAYS = 7

# Gom nhiều địa điểm rồi MERGE một lần.
MERGE_BATCH_ROWS = 100_000
MAX_RETRIES = 5
MAX_SERVER_ATTEMPTS = 2
RETRY_DELAY_SECONDS = 3
MAX_WINDOW_DAYS = 30

# Tạm hoãn các khoảng đang lỗi trước ngày này, tính theo ngày Việt Nam.
# Đổi ngày sau khi kiểm tra API. Đặt None để khôi phục nạp bù bình thường.
MIN_INGEST_DATE_VN = "2026-12-25"

# Bảng theo dõi riêng, nằm ngoài đường dẫn của bảng Bronze.
PENDING_PATH = BRONZE_PATH.rstrip("/") + "_pending_hours"
PENDING_SCHEMA = "location_key string, time_utc string, http_status int"
PENDING_KEYS = "t.location_key = s.location_key AND t.time_utc = s.time_utc"
TRANSIENT_HTTP_STATUS = (500, 502, 503, 504)
CHECKPOINT_WINDOWS = 32
ONE_HOUR = timedelta(hours=1)
UTC_TEXT_FORMAT = "%Y-%m-%d %H:%M"

REQUEST_INTERVAL_SECONDS = 1.2
MAX_429_RETRIES = 2

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
MIN_INGEST_UTC = (
    datetime.fromisoformat(MIN_INGEST_DATE_VN)
    .replace(tzinfo=VN_TZ)
    .astimezone(timezone.utc)
    if MIN_INGEST_DATE_VN is not None
    else None
)

session = requests.Session()
last_request_time = 0.0


# ============================================================
# 2. TIME FUNCTIONS
# ============================================================

def iso_utc(value):
    return (
        value.astimezone(timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


def get_cutoff_utc():
    """
    Cutoff = midnight at the start of today in Vietnam.
    Keep timestamps strictly earlier than this cutoff.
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
    Bronze time_utc format:
    YYYY-MM-DD HH:mm
    """
    if isinstance(value, datetime):
        parsed = value
    else:
        parsed = datetime.fromisoformat(
            str(value).replace("Z", "+00:00")
        )

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)

    return parsed.astimezone(timezone.utc)


def split_time_windows(start_dt, end_dt):
    """
    Split an inclusive hourly interval into windows.
    Each window contains at most MAX_WINDOW_DAYS days.
    """
    current = start_dt
    windows = []

    while current <= end_dt:
        window_end = min(
            current
            + timedelta(days=MAX_WINDOW_DAYS)
            - timedelta(hours=1),
            end_dt,
        )

        windows.append((current, window_end))

        # Continue at the next hour to avoid overlapping
        # the boundary timestamp between adjacent windows.
        current = window_end + timedelta(hours=1)

    return windows


# ============================================================
# 3. GET LAST TIMESTAMP FOR EACH LOCATION
# ============================================================

def get_location_start(location, watermarks):
    max_time = watermarks.get(location["location_key"])

    if max_time is None:
        return START_UTC

    return max(
        START_UTC,
        parse_time_utc(max_time) - timedelta(days=OVERLAP_DAYS),
    )


# ============================================================
# 4. REQUEST OPENWEATHER WITH RATE LIMIT AND RETRIES
# ============================================================

class RetryableWindowError(RuntimeError):
    """Một cửa sổ cần được lưu để thử lại sau."""

    def __init__(self, message, http_status=None):
        super().__init__(message)
        self.http_status = http_status


def request_history(location, start_dt, end_dt):
    """
    Request historical air pollution data for one location
    and one time window.

    Enforce a minimum interval between HTTP requests.
    Retry transient errors and handle HTTP 429 separately.
    """
    global last_request_time

    params = {
        "lat": location["latitude"],
        "lon": location["longitude"],
        "start": int(start_dt.timestamp()),
        "end": int(end_dt.timestamp()),
        "appid": API_KEY,
    }

    rate_limit_retries = 0

    for attempt in range(1, MAX_RETRIES + 1):

        # Global minimum interval between HTTP requests.
        elapsed = time.monotonic() - last_request_time

        if elapsed < REQUEST_INTERVAL_SECONDS:
            time.sleep(
                REQUEST_INTERVAL_SECONDS - elapsed
            )

        try:
            last_request_time = time.monotonic()

            response = session.get(
                API_URL,
                params=params,
                timeout=60,
            )

            if response.status_code == 200:
                result = response.json()

                if "list" not in result:
                    raise RuntimeError(
                        "OpenWeather response has no 'list' field."
                    )

                return result["list"]

            # Rate limit: retry a limited number of times.
            if response.status_code == 429:
                rate_limit_retries += 1

                if rate_limit_retries > MAX_429_RETRIES:
                    raise RuntimeError(
                        "OpenWeather HTTP 429 persisted after retries. "
                        "Stopping to avoid repeated requests."
                    )

                retry_after = response.headers.get(
                    "Retry-After"
                )

                try:
                    wait_seconds = float(retry_after)
                except (TypeError, ValueError):
                    wait_seconds = 60 * rate_limit_retries

                print(
                    f"HTTP 429 | Waiting {wait_seconds:.0f}s "
                    f"before retry "
                    f"({rate_limit_retries}/{MAX_429_RETRIES})"
                )

                time.sleep(wait_seconds)
                continue

            # Temporary server errors.
            if response.status_code in TRANSIENT_HTTP_STATUS:
                if attempt >= MAX_SERVER_ATTEMPTS:
                    raise RetryableWindowError(
                        f"HTTP {response.status_code} sau {attempt} lần thử",
                        http_status=response.status_code,
                    )

                wait_seconds = min(
                    RETRY_DELAY_SECONDS * (2 ** (attempt - 1)),
                    120,
                ) + random.uniform(0, 1)

                print(
                    f"HTTP {response.status_code} | "
                    f"Retry {attempt}/{MAX_SERVER_ATTEMPTS} "
                    f"in {wait_seconds:.1f}s"
                )

                time.sleep(wait_seconds)
                continue

            # Invalid key, permission error, invalid request, etc.
            raise RuntimeError(f"OpenWeather HTTP {response.status_code}.")

        except (
            requests.Timeout,
            requests.ConnectionError,
        ) as exc:
            if attempt == MAX_RETRIES:
                raise RetryableWindowError(
                    f"{type(exc).__name__} sau {MAX_RETRIES} lần thử"
                ) from None

            wait_seconds = min(
                RETRY_DELAY_SECONDS * (2 ** (attempt - 1)),
                120,
            ) + random.uniform(0, 1)

            print(
                f"Lỗi kết nối | {type(exc).__name__} | "
                f"Retry {attempt}/{MAX_RETRIES} "
                f"in {wait_seconds:.1f}s"
            )

            time.sleep(wait_seconds)
        except requests.RequestException as exc:
            # Không đưa URL chứa appid vào traceback.
            raise RuntimeError(f"Lỗi gọi OpenWeather: {type(exc).__name__}.") from None

    raise RuntimeError(
        f"OpenWeather request failed after {MAX_RETRIES} attempts."
    )


# ============================================================
# 5. TRANSFORM API JSON INTO BRONZE ROWS
# ============================================================

def to_float(value):
    return float(value) if value is not None else None


def transform_records(location, api_records, cutoff_utc, start_dt):
    """
    Flatten API records and discard timestamps at or after
    the Vietnam-midnight cutoff.
    """
    rows = []

    ingested_at = (
        datetime.now(timezone.utc)
        .strftime("%Y-%m-%dT%H:%M:%SZ")
    )

    for item in api_records:
        timestamp = datetime.fromtimestamp(
            int(item["dt"]),
            tz=timezone.utc,
        )

        # Strict cutoff: timestamp must be earlier than cutoff.
        if timestamp < start_dt or timestamp >= cutoff_utc:
            continue

        components = item.get("components") or {}
        main = item.get("main") or {}

        rows.append({
            "location_key": location["location_key"],
            "location_name": location["location_name"],
            "location_type": location["location_type"],
            "latitude": float(location["latitude"]),
            "longitude": float(location["longitude"]),

            "time_utc": timestamp.strftime(
                "%Y-%m-%d %H:%M"
            ),

            "aqi": (
                int(main["aqi"])
                if main.get("aqi") is not None
                else None
            ),

            "co": to_float(components.get("co")),
            "no": to_float(components.get("no")),
            "no2": to_float(components.get("no2")),
            "o3": to_float(components.get("o3")),
            "so2": to_float(components.get("so2")),
            "pm2_5": to_float(components.get("pm2_5")),
            "pm10": to_float(components.get("pm10")),
            "nh3": to_float(components.get("nh3")),

            "ingested_at_utc": ingested_at,
            "source": "openweather_air_pollution",
        })

    return rows


# ============================================================
# 6. MERGE INTO BRONZE
# ============================================================

def merge_to_bronze(rows):
    """
    Upsert by location_key + time_utc.
    Existing records are updated; new records are inserted.
    """
    if not rows:
        return 0

    started = time.perf_counter()

    df = (
        spark.createDataFrame(
            rows,
            schema=BRONZE_SCHEMA,
        )
        .dropDuplicates([
            "location_key",
            "time_utc",
        ])
        .coalesce(1)
    )

    delta_table = DeltaTable.forPath(
        spark,
        BRONZE_PATH,
    )

    # Không update chỉ vì ingested_at_utc thay đổi.
    value_columns = [
        "location_name", "location_type", "latitude", "longitude", "aqi",
        "co", "no", "no2", "o3", "so2", "pm2_5", "pm10", "nh3", "source",
    ]
    changed_condition = "NOT (" + " AND ".join(
        f"target.`{column}` <=> source.`{column}`"
        for column in value_columns
    ) + ")"

    (
        delta_table.alias("target")
        .merge(
            df.alias("source"),
            """
            target.location_key = source.location_key
            AND target.time_utc = source.time_utc
            """,
        )
        .whenMatchedUpdateAll(condition=changed_condition)
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(
        f"MERGE | input_rows={len(rows):,} | "
        f"seconds={time.perf_counter() - started:.1f}"
    )
    return len(rows)


# ============================================================
# 7. THEO DÕI CÁC GIỜ CẦN NẠP BÙ
# ============================================================

def load_pending_hours():
    pending = defaultdict(set)
    if DeltaTable.isDeltaTable(spark, PENDING_PATH):
        rows = (
            spark.read.format("delta").load(PENDING_PATH)
            .select("location_key", "time_utc")
            .collect()
        )
        for row in rows:
            pending[row["location_key"]].add(parse_time_utc(row["time_utc"]))
    return pending


def save_pending_hours(failed_hours):
    if not failed_hours:
        return

    rows = [
        (key, hour.strftime(UTC_TEXT_FORMAT), status)
        for (key, hour), status in failed_hours.items()
    ]
    batch = spark.createDataFrame(rows, schema=PENDING_SCHEMA)
    table = (
        DeltaTable.createIfNotExists(spark)
        .location(PENDING_PATH)
        .addColumns(batch.schema)
        .execute()
    )
    (
        table.alias("t")
        .merge(batch.alias("s"), PENDING_KEYS)
        .whenNotMatchedInsertAll()
        .execute()
    )


def remove_pending_hours(recovered_hours):
    if not recovered_hours:
        return

    rows = [(key, hour.strftime(UTC_TEXT_FORMAT)) for key, hour in recovered_hours]
    batch = spark.createDataFrame(rows, schema="location_key string, time_utc string")
    (
        DeltaTable.forPath(spark, PENDING_PATH).alias("t")
        .merge(batch.alias("s"), PENDING_KEYS)
        .whenMatchedDelete()
        .execute()
    )


def plan_windows(start_dt, end_dt, pending_hours):
    # Các giờ chờ nằm trong cửa sổ thường sẽ được truy vấn cùng lô mới.
    windows = split_time_windows(start_dt, end_dt)
    # Gom các giờ cũ còn chờ thành những khoảng liên tiếp trước khi chia cửa sổ.
    older_hours = sorted(hour for hour in pending_hours if hour < start_dt and hour <= end_dt)
    if older_hours:
        first = last = older_hours[0]
        for hour in older_hours[1:]:
            if hour != last + ONE_HOUR:
                windows.extend(split_time_windows(first, last))
                first = hour
            last = hour
        windows.extend(split_time_windows(first, last))
    return windows


def fetch_window(location, window_start, window_end, cutoff_utc):
    started = time.perf_counter()
    api_records = request_history(location, window_start, window_end)
    rows = transform_records(location, api_records, cutoff_utc, window_start)
    rows = [row for row in rows if parse_time_utc(row["time_utc"]) <= window_end]

    expected = int((window_end - window_start) / ONE_HOUR) + 1
    received = {parse_time_utc(row["time_utc"]) for row in rows}
    print(
        f"API | {location['location_key']} | {iso_utc(window_start)} -> {iso_utc(window_end)} "
        f"| rows={len(rows):,} | missing={expected - len(received)} "
        f"| seconds={time.perf_counter() - started:.1f}"
    )
    return rows, received


def persist_batch(rows, failed_hours, recovered_hours, pending):
    # Nếu ghi danh sách chờ thất bại, dừng trước khi có thể đẩy watermark đi.
    save_pending_hours(failed_hours)
    for key, hour in failed_hours:
        pending[key].add(hour)

    # Nếu MERGE Bronze thất bại, các giờ chờ nạp bù vẫn được giữ lại.
    written_rows = merge_to_bronze(rows)
    remove_pending_hours(recovered_hours)
    for key, hour in recovered_hours:
        pending[key].remove(hour)
    return written_rows


def main():
    print("OPENWEATHER BRONZE - INCREMENTAL LOAD")
    print(f"INCREMENTAL | file={__file__} | MAX_WINDOW_DAYS={MAX_WINDOW_DAYS}")

    if not DeltaTable.isDeltaTable(spark, BRONZE_PATH):
        raise RuntimeError("Chưa có bảng Bronze. Chạy initial trước.")

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    started = time.perf_counter()
    watermark_rows = (
        spark.read.format("delta").load(BRONZE_PATH)
        .groupBy("location_key")
        .agg(F.max("time_utc").alias("max_time"))
        .collect()
    )
    watermarks = {row["location_key"]: row["max_time"] for row in watermark_rows}
    print(f"WATERMARK | seconds={time.perf_counter() - started:.1f}")

    cutoff_utc = get_cutoff_utc()
    end_dt = cutoff_utc - ONE_HOUR
    pending = load_pending_hours()
    print(f"Số giờ đang chờ nạp bù từ các lượt trước: {sum(map(len, pending.values())):,}")
    if MIN_INGEST_UTC is not None:
        deferred_count = sum(
            hour < MIN_INGEST_UTC
            for hours in pending.values()
            for hour in hours
        )
        print(
            f"GIỚI HẠN INGEST | từ ngày VN={MIN_INGEST_DATE_VN} "
            f"| UTC={iso_utc(MIN_INGEST_UTC)} "
            f"| số giờ chờ cũ tạm hoãn={deferred_count:,}"
        )

    rows_buffer = []
    failed_hours = {}
    recovered_hours = set()
    written_rows = 0
    recovered_count = 0
    earliest_recovered = None
    failed_windows = 0
    windows_in_batch = 0

    # Chạy phần incremental từ cũ đến mới cho mỗi địa điểm. Nếu dừng giữa chừng,
    # watermark vừa ghi không vượt qua các cửa sổ incremental chưa được thử.
    for index, location in enumerate(LOCATIONS, start=1):
        key = location["location_key"]
        start_dt = get_location_start(location, watermarks)
        if MIN_INGEST_UTC is not None:
            start_dt = max(start_dt, MIN_INGEST_UTC)
            # Chỉ lọc các giờ sẽ truy vấn; không xóa các giờ chờ cũ.
            pending_to_retry = {
                hour for hour in pending[key]
                if hour >= MIN_INGEST_UTC
            }
        else:
            pending_to_retry = pending[key]

        print(f"\n[{index}/{len(LOCATIONS)}] {location['location_name']}")
        for window_start, window_end in plan_windows(start_dt, end_dt, pending_to_retry):
            windows_in_batch += 1

            try:
                rows, received = fetch_window(location, window_start, window_end, cutoff_utc)
            except RetryableWindowError as exc:
                failed_windows += 1
                hour = window_start
                while hour <= window_end:
                    failed_hours[(key, hour)] = exc.http_status
                    hour += ONE_HOUR
                print(
                    f"CHỜ NẠP BÙ | {key} | {iso_utc(window_start)} -> "
                    f"{iso_utc(window_end)} | {exc}"
                )
            else:
                rows_buffer.extend(rows)
                recovered_hours.update((key, hour) for hour in received & pending[key])

            # Chia nhỏ giao dịch khi gặp lỗi hoặc đang nạp bù, tránh giữ lâu trong bộ nhớ.
            if len(rows_buffer) >= MERGE_BATCH_ROWS or (
                windows_in_batch >= CHECKPOINT_WINDOWS and (failed_hours or recovered_hours)
            ):
                written_rows += persist_batch(rows_buffer, failed_hours, recovered_hours, pending)
                if recovered_hours:
                    batch_first = min(hour for _, hour in recovered_hours)
                    earliest_recovered = min(earliest_recovered or batch_first, batch_first)
                    recovered_count += len(recovered_hours)
                rows_buffer.clear()
                failed_hours.clear()
                recovered_hours.clear()
                windows_in_batch = 0

    written_rows += persist_batch(rows_buffer, failed_hours, recovered_hours, pending)
    if recovered_hours:
        batch_first = min(hour for _, hour in recovered_hours)
        earliest_recovered = min(earliest_recovered or batch_first, batch_first)
        recovered_count += len(recovered_hours)

    pending_count = sum(map(len, pending.values()))
    print(f"Số dòng đưa vào MERGE Bronze: {written_rows:,}")
    print(f"Số cửa sổ lỗi sau khi thử lại: {failed_windows:,}")
    print(f"Số giờ đã nạp bù: {recovered_count:,}")
    print(f"Số giờ còn chờ nạp bù: {pending_count:,}")
    if earliest_recovered is not None:
        print(
            f"NẠP BÙ | Mốc sớm nhất UTC={iso_utc(earliest_recovered)} "
            f"| ngày VN={earliest_recovered.astimezone(VN_TZ).date()} "
            "| Kiểm tra cửa sổ Silver và Gold nếu dữ liệu nằm ngoài phần xử lý gia tăng."
        )
    if pending_count:
        print(f"CẢNH BÁO | Còn giờ chờ nạp bù tại {PENDING_PATH}")
        if not written_rows:
            raise RuntimeError("Lượt này chưa ghi được dòng Bronze nào và còn giờ chờ nạp bù.")
    print(f"Tổng thời gian: {time.perf_counter() - started:.1f} giây")


if __name__ == "__main__":
    try:
        main()
    finally:
        session.close()
        spark.stop()
