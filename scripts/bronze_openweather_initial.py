
import os
import time
import requests

from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
)

# ============================================================
# 1. CONFIG
# ============================================================

# Cùng danh sách 69 địa điểm, không import script khởi tạo Spark.
LOCATIONS = [
    {'location_key': 'capital_ha_noi', 'location_name': 'Hà Nội', 'location_type': 'province_capital', 'latitude': 21.0285, 'longitude': 105.8542},
    {'location_key': 'capital_tp_ho_chi_minh', 'location_name': 'TP. Hồ Chí Minh', 'location_type': 'province_capital', 'latitude': 10.7769, 'longitude': 106.7009},
    {'location_key': 'capital_hai_phong', 'location_name': 'Hải Phòng', 'location_type': 'province_capital', 'latitude': 20.8449, 'longitude': 106.6881},
    {'location_key': 'capital_da_nang', 'location_name': 'Đà Nẵng', 'location_type': 'province_capital', 'latitude': 16.0544, 'longitude': 108.2022},
    {'location_key': 'capital_can_tho', 'location_name': 'Cần Thơ', 'location_type': 'province_capital', 'latitude': 10.0452, 'longitude': 105.7469},
    {'location_key': 'capital_thua_thien_hue', 'location_name': 'Huế', 'location_type': 'province_capital', 'latitude': 16.4637, 'longitude': 107.5909},
    {'location_key': 'capital_ha_giang', 'location_name': 'Hà Giang', 'location_type': 'province_capital', 'latitude': 22.8233, 'longitude': 104.9836},
    {'location_key': 'capital_cao_bang', 'location_name': 'Cao Bằng', 'location_type': 'province_capital', 'latitude': 22.6657, 'longitude': 106.2522},
    {'location_key': 'capital_bac_kan', 'location_name': 'Bắc Kạn', 'location_type': 'province_capital', 'latitude': 22.147, 'longitude': 105.8348},
    {'location_key': 'capital_tuyen_quang', 'location_name': 'Tuyên Quang', 'location_type': 'province_capital', 'latitude': 21.8233, 'longitude': 105.2181},
    {'location_key': 'capital_lao_cai', 'location_name': 'Lào Cai', 'location_type': 'province_capital', 'latitude': 22.4856, 'longitude': 103.9707},
    {'location_key': 'capital_dien_bien', 'location_name': 'Điện Biên Phủ', 'location_type': 'province_capital', 'latitude': 21.386, 'longitude': 103.023},
    {'location_key': 'capital_lai_chau', 'location_name': 'Lai Châu', 'location_type': 'province_capital', 'latitude': 22.3964, 'longitude': 103.458},
    {'location_key': 'capital_son_la', 'location_name': 'Sơn La', 'location_type': 'province_capital', 'latitude': 21.3256, 'longitude': 103.9188},
    {'location_key': 'capital_yen_bai', 'location_name': 'Yên Bái', 'location_type': 'province_capital', 'latitude': 21.7229, 'longitude': 104.9113},
    {'location_key': 'capital_hoa_binh', 'location_name': 'Hòa Bình', 'location_type': 'province_capital', 'latitude': 20.8171, 'longitude': 105.3376},
    {'location_key': 'capital_thai_nguyen', 'location_name': 'Thái Nguyên', 'location_type': 'province_capital', 'latitude': 21.5928, 'longitude': 105.8442},
    {'location_key': 'capital_lang_son', 'location_name': 'Lạng Sơn', 'location_type': 'province_capital', 'latitude': 21.8537, 'longitude': 106.7615},
    {'location_key': 'capital_quang_ninh', 'location_name': 'Hạ Long', 'location_type': 'province_capital', 'latitude': 20.9712, 'longitude': 107.0448},
    {'location_key': 'capital_bac_giang', 'location_name': 'Bắc Giang', 'location_type': 'province_capital', 'latitude': 21.2819, 'longitude': 106.1975},
    {'location_key': 'capital_phu_tho', 'location_name': 'Việt Trì', 'location_type': 'province_capital', 'latitude': 21.3227, 'longitude': 105.402},
    {'location_key': 'capital_vinh_phuc', 'location_name': 'Vĩnh Yên', 'location_type': 'province_capital', 'latitude': 21.3089, 'longitude': 105.6049},
    {'location_key': 'capital_bac_ninh', 'location_name': 'Bắc Ninh', 'location_type': 'province_capital', 'latitude': 21.1861, 'longitude': 106.0763},
    {'location_key': 'capital_hai_duong', 'location_name': 'Hải Dương', 'location_type': 'province_capital', 'latitude': 20.9373, 'longitude': 106.3146},
    {'location_key': 'capital_hung_yen', 'location_name': 'Hưng Yên', 'location_type': 'province_capital', 'latitude': 20.6464, 'longitude': 106.0511},
    {'location_key': 'capital_thai_binh', 'location_name': 'Thái Bình', 'location_type': 'province_capital', 'latitude': 20.4463, 'longitude': 106.3366},
    {'location_key': 'capital_ha_nam', 'location_name': 'Phủ Lý', 'location_type': 'province_capital', 'latitude': 20.5411, 'longitude': 105.9139},
    {'location_key': 'capital_nam_dinh', 'location_name': 'Nam Định', 'location_type': 'province_capital', 'latitude': 20.4388, 'longitude': 106.1621},
    {'location_key': 'capital_ninh_binh', 'location_name': 'Ninh Bình', 'location_type': 'province_capital', 'latitude': 20.2506, 'longitude': 105.9745},
    {'location_key': 'capital_thanh_hoa', 'location_name': 'Thanh Hóa', 'location_type': 'province_capital', 'latitude': 19.8067, 'longitude': 105.7852},
    {'location_key': 'capital_nghe_an', 'location_name': 'Vinh', 'location_type': 'province_capital', 'latitude': 18.6796, 'longitude': 105.6813},
    {'location_key': 'capital_ha_tinh', 'location_name': 'Hà Tĩnh', 'location_type': 'province_capital', 'latitude': 18.3428, 'longitude': 105.9057},
    {'location_key': 'capital_quang_binh', 'location_name': 'Đồng Hới', 'location_type': 'province_capital', 'latitude': 17.469, 'longitude': 106.6222},
    {'location_key': 'capital_quang_tri', 'location_name': 'Đông Hà', 'location_type': 'province_capital', 'latitude': 16.8163, 'longitude': 107.1003},
    {'location_key': 'capital_quang_nam', 'location_name': 'Tam Kỳ', 'location_type': 'province_capital', 'latitude': 15.5736, 'longitude': 108.474},
    {'location_key': 'capital_quang_ngai', 'location_name': 'Quảng Ngãi', 'location_type': 'province_capital', 'latitude': 15.1214, 'longitude': 108.8044},
    {'location_key': 'capital_binh_dinh', 'location_name': 'Quy Nhơn', 'location_type': 'province_capital', 'latitude': 13.7765, 'longitude': 109.2237},
    {'location_key': 'capital_phu_yen', 'location_name': 'Tuy Hòa', 'location_type': 'province_capital', 'latitude': 13.0955, 'longitude': 109.3209},
    {'location_key': 'capital_khanh_hoa', 'location_name': 'Nha Trang', 'location_type': 'province_capital', 'latitude': 12.2388, 'longitude': 109.1967},
    {'location_key': 'capital_ninh_thuan', 'location_name': 'Phan Rang – Tháp Chàm', 'location_type': 'province_capital', 'latitude': 11.5646, 'longitude': 108.9886},
    {'location_key': 'capital_binh_thuan', 'location_name': 'Phan Thiết', 'location_type': 'province_capital', 'latitude': 10.9289, 'longitude': 108.1021},
    {'location_key': 'capital_kon_tum', 'location_name': 'Kon Tum', 'location_type': 'province_capital', 'latitude': 14.3545, 'longitude': 108.0076},
    {'location_key': 'capital_gia_lai', 'location_name': 'Pleiku', 'location_type': 'province_capital', 'latitude': 13.9833, 'longitude': 108.0},
    {'location_key': 'capital_dak_lak', 'location_name': 'Buôn Ma Thuột', 'location_type': 'province_capital', 'latitude': 12.6667, 'longitude': 108.0383},
    {'location_key': 'capital_dak_nong', 'location_name': 'Gia Nghĩa', 'location_type': 'province_capital', 'latitude': 12.0034, 'longitude': 107.6906},
    {'location_key': 'capital_lam_dong', 'location_name': 'Đà Lạt', 'location_type': 'province_capital', 'latitude': 11.9404, 'longitude': 108.4583},
    {'location_key': 'capital_binh_phuoc', 'location_name': 'Đồng Xoài', 'location_type': 'province_capital', 'latitude': 11.5349, 'longitude': 106.887},
    {'location_key': 'capital_tay_ninh', 'location_name': 'Tây Ninh', 'location_type': 'province_capital', 'latitude': 11.31, 'longitude': 106.0983},
    {'location_key': 'capital_binh_duong', 'location_name': 'Thủ Dầu Một', 'location_type': 'province_capital', 'latitude': 10.9804, 'longitude': 106.6519},
    {'location_key': 'capital_dong_nai', 'location_name': 'Biên Hòa', 'location_type': 'province_capital', 'latitude': 10.9574, 'longitude': 106.8426},
    {'location_key': 'capital_ba_ria_vung_tau', 'location_name': 'Bà Rịa', 'location_type': 'province_capital', 'latitude': 10.4963, 'longitude': 107.1685},
    {'location_key': 'capital_long_an', 'location_name': 'Tân An', 'location_type': 'province_capital', 'latitude': 10.5434, 'longitude': 106.412},
    {'location_key': 'capital_tien_giang', 'location_name': 'Mỹ Tho', 'location_type': 'province_capital', 'latitude': 10.36, 'longitude': 106.36},
    {'location_key': 'capital_ben_tre', 'location_name': 'Bến Tre', 'location_type': 'province_capital', 'latitude': 10.2434, 'longitude': 106.3756},
    {'location_key': 'capital_tra_vinh', 'location_name': 'Trà Vinh', 'location_type': 'province_capital', 'latitude': 9.9347, 'longitude': 106.3453},
    {'location_key': 'capital_vinh_long', 'location_name': 'Vĩnh Long', 'location_type': 'province_capital', 'latitude': 10.2537, 'longitude': 105.9722},
    {'location_key': 'capital_dong_thap', 'location_name': 'Cao Lãnh', 'location_type': 'province_capital', 'latitude': 10.4602, 'longitude': 105.6368},
    {'location_key': 'capital_an_giang', 'location_name': 'Long Xuyên', 'location_type': 'province_capital', 'latitude': 10.3759, 'longitude': 105.4185},
    {'location_key': 'capital_kien_giang', 'location_name': 'Rạch Giá', 'location_type': 'province_capital', 'latitude': 10.0125, 'longitude': 105.0809},
    {'location_key': 'capital_hau_giang', 'location_name': 'Vị Thanh', 'location_type': 'province_capital', 'latitude': 9.7845, 'longitude': 105.47},
    {'location_key': 'capital_soc_trang', 'location_name': 'Sóc Trăng', 'location_type': 'province_capital', 'latitude': 9.6025, 'longitude': 105.9739},
    {'location_key': 'capital_bac_lieu', 'location_name': 'Bạc Liêu', 'location_type': 'province_capital', 'latitude': 9.294, 'longitude': 105.7216},
    {'location_key': 'capital_ca_mau', 'location_name': 'Cà Mau', 'location_type': 'province_capital', 'latitude': 9.1769, 'longitude': 105.1524},
    {'location_key': 'openaq_2161292', 'location_name': 'Số 46, phố Lưu Quang Vũ', 'location_type': 'openaq_station', 'latitude': 21.0152, 'longitude': 105.7999},
    {'location_key': 'openaq_2161306', 'location_name': 'Minh Khai - Bắc Từ Liêm', 'location_type': 'openaq_station', 'latitude': 21.05, 'longitude': 105.74},
    {'location_key': 'openaq_3276359', 'location_name': 'CMT8', 'location_type': 'openaq_station', 'latitude': 10.78533, 'longitude': 106.67029},
    {'location_key': 'openaq_4946812', 'location_name': 'Công viên Nhân Chính - Khuất Duy Tiến', 'location_type': 'openaq_station', 'latitude': 21.0031, 'longitude': 105.7947},
    {'location_key': 'openaq_4946813', 'location_name': 'Bạch Mai - Giải Phóng - ĐHBK', 'location_type': 'openaq_station', 'latitude': 21.0052, 'longitude': 105.8418},
    {'location_key': 'openaq_6123215', 'location_name': 'OceanPark', 'location_type': 'openaq_station', 'latitude': 20.9933, 'longitude': 105.9441},
]

API_URL = (
    "https://api.openweathermap.org/data/2.5/"
    "air_pollution/history"
)

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "MinioAdmin123!"

BRONZE_PATH = "s3a://air-quality/bronze/openweather_air_pollution"

START_UTC = datetime(2024, 1, 29, 0, 0, tzinfo=timezone.utc)

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")

# Mỗi request tối đa 30 ngày
MAX_WINDOW_DAYS = 30

# Gom nhiều response API rồi mới ghi một batch Delta.
WRITE_BATCH_ROWS = 100_000

MAX_ATTEMPTS = 5
RETRY_DELAY_SECONDS = 3
REQUEST_INTERVAL_SECONDS = 1.2

# Thử nghiệm trước bằng một địa điểm và 7 ngày.
# Khi thử thành công, đổi thành None để chạy toàn bộ 69 địa điểm.
TEST_LOCATION_LIMIT = None
TEST_DAYS = None

# ============================================================
# SPARK
# ============================================================

spark = (
    SparkSession.builder
    .appName("OpenWeather-Bronze-Initial-Load")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem",
    )
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension",
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# ============================================================
# 2. BRONZE SCHEMA
# ============================================================

BRONZE_SCHEMA = StructType([
    StructField("location_key", StringType(), False),
    StructField("location_name", StringType(), False),
    StructField("location_type", StringType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False),

    StructField("time_utc", StringType(), False),

    StructField("aqi", IntegerType(), True),

    StructField("co", DoubleType(), True),
    StructField("no", DoubleType(), True),
    StructField("no2", DoubleType(), True),
    StructField("o3", DoubleType(), True),
    StructField("so2", DoubleType(), True),
    StructField("pm2_5", DoubleType(), True),
    StructField("pm10", DoubleType(), True),
    StructField("nh3", DoubleType(), True),

    StructField("ingested_at_utc", StringType(), False),
    StructField("source", StringType(), False),
])

# ============================================================
# 3. DATE RANGE
# ============================================================

now_vn = datetime.now(VN_TZ)

cutoff_vn = now_vn.replace(
    hour=0, minute=0, second=0, microsecond=0
)

# Kết thúc tại giờ cuối cùng trước ngày hiện tại ở Việt Nam
END_UTC = cutoff_vn.astimezone(timezone.utc) - timedelta(hours=1)

if TEST_DAYS is not None:
    END_UTC = min(
        END_UTC,
        START_UTC + timedelta(days=TEST_DAYS) - timedelta(hours=1)
    )

if START_UTC > END_UTC:
    raise ValueError("Khoang thoi gian khong hop le.")

locations_to_process = (
    LOCATIONS[:TEST_LOCATION_LIMIT]
    if TEST_LOCATION_LIMIT is not None
    else LOCATIONS
)

print("=" * 65)
print("OPENWEATHER AIR POLLUTION - INITIAL LOAD")
print("=" * 65)
print("Bronze path:", BRONZE_PATH)
print("Start UTC:", START_UTC.isoformat())
print("End UTC:", END_UTC.isoformat())
print("Locations:", len(locations_to_process))
print("Window days:", MAX_WINDOW_DAYS)

def to_float(value):
    return float(value) if value is not None else None

# ============================================================
# 4. API REQUEST WITH RETRIES
# ============================================================

session = requests.Session()


def request_history(location, start_dt, end_dt):
    params = {
        "lat": location["latitude"],
        "lon": location["longitude"],
        "start": int(start_dt.timestamp()),
        "end": int(end_dt.timestamp()),
        "appid": API_KEY,
    }

    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = session.get(
                API_URL,
                params=params,
                timeout=60,
            )

            if response.status_code == 200:
                result = response.json()

                if "list" not in result:
                    raise RuntimeError(
                        "API tra ve JSON khong co truong list."
                    )

                time.sleep(REQUEST_INTERVAL_SECONDS)
                return result["list"]

            if response.status_code in (429, 500, 502, 503, 504):
                if attempt == MAX_ATTEMPTS:
                    response.raise_for_status()

                retry_after = response.headers.get("Retry-After")

                try:
                    wait_seconds = float(retry_after)
                except (TypeError, ValueError):
                    wait_seconds = RETRY_DELAY_SECONDS * (2 ** (attempt - 1))

                time.sleep(min(wait_seconds, 120))
                continue

            # Lỗi key/quyền truy cập hoặc request không hợp lệ
            response.raise_for_status()

        except (requests.Timeout, requests.ConnectionError):
            if attempt == MAX_ATTEMPTS:
                raise

            time.sleep(
                min(RETRY_DELAY_SECONDS * (2 ** (attempt - 1)), 120)
            )

    return []


# ============================================================
# 5. FLATTEN API JSON
# ============================================================

def transform_records(location, api_records, start_dt, end_dt):
    ingested_at = datetime.now(timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    rows = []

    for item in api_records:
        timestamp = datetime.fromtimestamp(
            int(item["dt"]),
            tz=timezone.utc,
        )

        # Chỉ giữ dữ liệu trong đúng cửa sổ đã yêu cầu.
        if timestamp < start_dt or timestamp > end_dt:
            continue

        components = item.get("components") or {}
        main = item.get("main") or {}

        rows.append({
            "location_key": location["location_key"],
            "location_name": location["location_name"],
            "location_type": location["location_type"],
            "latitude": float(location["latitude"]),
            "longitude": float(location["longitude"]),

            "time_utc": timestamp.strftime("%Y-%m-%d %H:%M"),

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
# 6. INITIAL LOAD
# ============================================================

# ============================================================
# 6. INITIAL LOAD
# ============================================================

def write_rows(rows, first_write):
    started = time.perf_counter()

    batch_df = (
        spark.createDataFrame(rows, schema=BRONZE_SCHEMA)
        .dropDuplicates(["location_key", "time_utc"])
        .coalesce(1)
    )

    mode = "overwrite" if first_write else "append"

    (
        batch_df.write
        .format("delta")
        .mode(mode)
        .save(BRONZE_PATH)
    )

    print(
        f"WRITE | mode={mode} | input_rows={len(rows):,} | "
        f"seconds={time.perf_counter() - started:.1f}"
    )


def main():
    API_KEY = os.getenv("OPENWEATHER_API_KEY")

    if not API_KEY:
        raise ValueError(
            "Chua co OPENWEATHER_API_KEY trong environment cua Jupyter."
        )
    # INITIAL sẽ ghi đè bảng ở batch đầu tiên, giống bản cũ.
    # Không chạy cùng lúc với incremental.
    total_rows = 0
    first_write = True
    buffer_rows = []
    started = time.perf_counter()

    for index, location in enumerate(locations_to_process, start=1):
        print(
            f"\n[{index}/{len(locations_to_process)}] "
            f"{location['location_name']}"
        )

        cursor = START_UTC

        while cursor <= END_UTC:
            window_end = min(
                cursor + timedelta(days=MAX_WINDOW_DAYS) - timedelta(hours=1),
                END_UTC,
            )

            api_started = time.perf_counter()
            api_records = request_history(location, cursor, window_end)
            rows = transform_records(location, api_records, cursor, window_end)

            expected_hours = int((window_end - cursor).total_seconds() / 3600) + 1
            received_hours = len({row["time_utc"] for row in rows})

            print(
                f"API | {cursor:%Y-%m-%d %H:%M} -> {window_end:%Y-%m-%d %H:%M} "
                f"| rows={len(rows):,} | missing={expected_hours - received_hours} "
                f"| seconds={time.perf_counter() - api_started:.1f}"
            )

            buffer_rows.extend(rows)
            total_rows += len(rows)

            if len(buffer_rows) >= WRITE_BATCH_ROWS:
                write_rows(buffer_rows, first_write)
                first_write = False
                buffer_rows.clear()

            cursor = window_end + timedelta(hours=1)

    if buffer_rows:
        write_rows(buffer_rows, first_write)
        first_write = False

    if first_write:
        raise RuntimeError("API không trả dữ liệu; chưa ghi bảng Bronze.")

    print("\nINITIAL LOAD COMPLETED")
    print(f"Total rows fetched: {total_rows:,}")
    print(f"Total seconds: {time.perf_counter() - started:.1f}")
    print("Delta path:", BRONZE_PATH)


if __name__ == "__main__":
    try:
        main()
    finally:
        spark.stop()
        session.close()