
# ============================================================
# Open-Meteo Bronze - Initial Load
# ============================================================

import time
import requests

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
)

# ============================================================
# CONFIG
# ============================================================

API_URL = "https://archive-api.open-meteo.com/v1/archive"

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "MinioAdmin123!"

BRONZE_PATH = "s3a://air-quality/bronze/open_meteo_weather"

MODEL = "ecmwf_ifs"

START_DATE = "2024-01-29"

# Variables returned by Open-Meteo Historical Weather API
HOURLY_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "dew_point_2m",
    "precipitation",
    "wind_speed_10m",
    "wind_direction_10m",
    "surface_pressure",
    "cloud_cover",
]

# ============================================================
# LOCATION INVENTORY
# ============================================================
# location_key is a stable identifier created by this project.
#
# location_type:
#   province_capital
#   openaq_station
#
# Keep each OpenAQ station's own coordinates.
# ============================================================

LOCATIONS = [
    # --------------------------------------------------------
    # 63 provincial capitals / provincial administrative centers
    # Historical administrative list supplied by the user
    # --------------------------------------------------------
    {"location_key": "capital_ha_noi", "location_name": "Hà Nội", "location_type": "province_capital", "latitude": 21.0285, "longitude": 105.8542},
    {"location_key": "capital_tp_ho_chi_minh", "location_name": "TP. Hồ Chí Minh", "location_type": "province_capital", "latitude": 10.7769, "longitude": 106.7009},
    {"location_key": "capital_hai_phong", "location_name": "Hải Phòng", "location_type": "province_capital", "latitude": 20.8449, "longitude": 106.6881},
    {"location_key": "capital_da_nang", "location_name": "Đà Nẵng", "location_type": "province_capital", "latitude": 16.0544, "longitude": 108.2022},
    {"location_key": "capital_can_tho", "location_name": "Cần Thơ", "location_type": "province_capital", "latitude": 10.0452, "longitude": 105.7469},
    {"location_key": "capital_thua_thien_hue", "location_name": "Huế", "location_type": "province_capital", "latitude": 16.4637, "longitude": 107.5909},
    {"location_key": "capital_ha_giang", "location_name": "Hà Giang", "location_type": "province_capital", "latitude": 22.8233, "longitude": 104.9836},
    {"location_key": "capital_cao_bang", "location_name": "Cao Bằng", "location_type": "province_capital", "latitude": 22.6657, "longitude": 106.2522},
    {"location_key": "capital_bac_kan", "location_name": "Bắc Kạn", "location_type": "province_capital", "latitude": 22.1470, "longitude": 105.8348},
    {"location_key": "capital_tuyen_quang", "location_name": "Tuyên Quang", "location_type": "province_capital", "latitude": 21.8233, "longitude": 105.2181},
    {"location_key": "capital_lao_cai", "location_name": "Lào Cai", "location_type": "province_capital", "latitude": 22.4856, "longitude": 103.9707},
    {"location_key": "capital_dien_bien", "location_name": "Điện Biên Phủ", "location_type": "province_capital", "latitude": 21.3860, "longitude": 103.0230},
    {"location_key": "capital_lai_chau", "location_name": "Lai Châu", "location_type": "province_capital", "latitude": 22.3964, "longitude": 103.4580},
    {"location_key": "capital_son_la", "location_name": "Sơn La", "location_type": "province_capital", "latitude": 21.3256, "longitude": 103.9188},
    {"location_key": "capital_yen_bai", "location_name": "Yên Bái", "location_type": "province_capital", "latitude": 21.7229, "longitude": 104.9113},
    {"location_key": "capital_hoa_binh", "location_name": "Hòa Bình", "location_type": "province_capital", "latitude": 20.8171, "longitude": 105.3376},
    {"location_key": "capital_thai_nguyen", "location_name": "Thái Nguyên", "location_type": "province_capital", "latitude": 21.5928, "longitude": 105.8442},
    {"location_key": "capital_lang_son", "location_name": "Lạng Sơn", "location_type": "province_capital", "latitude": 21.8537, "longitude": 106.7615},
    {"location_key": "capital_quang_ninh", "location_name": "Hạ Long", "location_type": "province_capital", "latitude": 20.9712, "longitude": 107.0448},
    {"location_key": "capital_bac_giang", "location_name": "Bắc Giang", "location_type": "province_capital", "latitude": 21.2819, "longitude": 106.1975},
    {"location_key": "capital_phu_tho", "location_name": "Việt Trì", "location_type": "province_capital", "latitude": 21.3227, "longitude": 105.4020},
    {"location_key": "capital_vinh_phuc", "location_name": "Vĩnh Yên", "location_type": "province_capital", "latitude": 21.3089, "longitude": 105.6049},
    {"location_key": "capital_bac_ninh", "location_name": "Bắc Ninh", "location_type": "province_capital", "latitude": 21.1861, "longitude": 106.0763},
    {"location_key": "capital_hai_duong", "location_name": "Hải Dương", "location_type": "province_capital", "latitude": 20.9373, "longitude": 106.3146},
    {"location_key": "capital_hung_yen", "location_name": "Hưng Yên", "location_type": "province_capital", "latitude": 20.6464, "longitude": 106.0511},
    {"location_key": "capital_thai_binh", "location_name": "Thái Bình", "location_type": "province_capital", "latitude": 20.4463, "longitude": 106.3366},
    {"location_key": "capital_ha_nam", "location_name": "Phủ Lý", "location_type": "province_capital", "latitude": 20.5411, "longitude": 105.9139},
    {"location_key": "capital_nam_dinh", "location_name": "Nam Định", "location_type": "province_capital", "latitude": 20.4388, "longitude": 106.1621},
    {"location_key": "capital_ninh_binh", "location_name": "Ninh Bình", "location_type": "province_capital", "latitude": 20.2506, "longitude": 105.9745},
    {"location_key": "capital_thanh_hoa", "location_name": "Thanh Hóa", "location_type": "province_capital", "latitude": 19.8067, "longitude": 105.7852},
    {"location_key": "capital_nghe_an", "location_name": "Vinh", "location_type": "province_capital", "latitude": 18.6796, "longitude": 105.6813},
    {"location_key": "capital_ha_tinh", "location_name": "Hà Tĩnh", "location_type": "province_capital", "latitude": 18.3428, "longitude": 105.9057},
    {"location_key": "capital_quang_binh", "location_name": "Đồng Hới", "location_type": "province_capital", "latitude": 17.4690, "longitude": 106.6222},
    {"location_key": "capital_quang_tri", "location_name": "Đông Hà", "location_type": "province_capital", "latitude": 16.8163, "longitude": 107.1003},
    {"location_key": "capital_quang_nam", "location_name": "Tam Kỳ", "location_type": "province_capital", "latitude": 15.5736, "longitude": 108.4740},
    {"location_key": "capital_quang_ngai", "location_name": "Quảng Ngãi", "location_type": "province_capital", "latitude": 15.1214, "longitude": 108.8044},
    {"location_key": "capital_binh_dinh", "location_name": "Quy Nhơn", "location_type": "province_capital", "latitude": 13.7765, "longitude": 109.2237},
    {"location_key": "capital_phu_yen", "location_name": "Tuy Hòa", "location_type": "province_capital", "latitude": 13.0955, "longitude": 109.3209},
    {"location_key": "capital_khanh_hoa", "location_name": "Nha Trang", "location_type": "province_capital", "latitude": 12.2388, "longitude": 109.1967},
    {"location_key": "capital_ninh_thuan", "location_name": "Phan Rang – Tháp Chàm", "location_type": "province_capital", "latitude": 11.5646, "longitude": 108.9886},
    {"location_key": "capital_binh_thuan", "location_name": "Phan Thiết", "location_type": "province_capital", "latitude": 10.9289, "longitude": 108.1021},
    {"location_key": "capital_kon_tum", "location_name": "Kon Tum", "location_type": "province_capital", "latitude": 14.3545, "longitude": 108.0076},
    {"location_key": "capital_gia_lai", "location_name": "Pleiku", "location_type": "province_capital", "latitude": 13.9833, "longitude": 108.0000},
    {"location_key": "capital_dak_lak", "location_name": "Buôn Ma Thuột", "location_type": "province_capital", "latitude": 12.6667, "longitude": 108.0383},
    {"location_key": "capital_dak_nong", "location_name": "Gia Nghĩa", "location_type": "province_capital", "latitude": 12.0034, "longitude": 107.6906},
    {"location_key": "capital_lam_dong", "location_name": "Đà Lạt", "location_type": "province_capital", "latitude": 11.9404, "longitude": 108.4583},
    {"location_key": "capital_binh_phuoc", "location_name": "Đồng Xoài", "location_type": "province_capital", "latitude": 11.5349, "longitude": 106.8870},
    {"location_key": "capital_tay_ninh", "location_name": "Tây Ninh", "location_type": "province_capital", "latitude": 11.3100, "longitude": 106.0983},
    {"location_key": "capital_binh_duong", "location_name": "Thủ Dầu Một", "location_type": "province_capital", "latitude": 10.9804, "longitude": 106.6519},
    {"location_key": "capital_dong_nai", "location_name": "Biên Hòa", "location_type": "province_capital", "latitude": 10.9574, "longitude": 106.8426},
    {"location_key": "capital_ba_ria_vung_tau", "location_name": "Bà Rịa", "location_type": "province_capital", "latitude": 10.4963, "longitude": 107.1685},
    {"location_key": "capital_long_an", "location_name": "Tân An", "location_type": "province_capital", "latitude": 10.5434, "longitude": 106.4120},
    {"location_key": "capital_tien_giang", "location_name": "Mỹ Tho", "location_type": "province_capital", "latitude": 10.3600, "longitude": 106.3600},
    {"location_key": "capital_ben_tre", "location_name": "Bến Tre", "location_type": "province_capital", "latitude": 10.2434, "longitude": 106.3756},
    {"location_key": "capital_tra_vinh", "location_name": "Trà Vinh", "location_type": "province_capital", "latitude": 9.9347, "longitude": 106.3453},
    {"location_key": "capital_vinh_long", "location_name": "Vĩnh Long", "location_type": "province_capital", "latitude": 10.2537, "longitude": 105.9722},
    {"location_key": "capital_dong_thap", "location_name": "Cao Lãnh", "location_type": "province_capital", "latitude": 10.4602, "longitude": 105.6368},
    {"location_key": "capital_an_giang", "location_name": "Long Xuyên", "location_type": "province_capital", "latitude": 10.3759, "longitude": 105.4185},
    {"location_key": "capital_kien_giang", "location_name": "Rạch Giá", "location_type": "province_capital", "latitude": 10.0125, "longitude": 105.0809},
    {"location_key": "capital_hau_giang", "location_name": "Vị Thanh", "location_type": "province_capital", "latitude": 9.7845, "longitude": 105.4700},
    {"location_key": "capital_soc_trang", "location_name": "Sóc Trăng", "location_type": "province_capital", "latitude": 9.6025, "longitude": 105.9739},
    {"location_key": "capital_bac_lieu", "location_name": "Bạc Liêu", "location_type": "province_capital", "latitude": 9.2940, "longitude": 105.7216},
    {"location_key": "capital_ca_mau", "location_name": "Cà Mau", "location_type": "province_capital", "latitude": 9.1769, "longitude": 105.1524},

    # --------------------------------------------------------
    # 6 OpenAQ stations
    # --------------------------------------------------------
    {"location_key": "openaq_2161292", "location_name": "Số 46, phố Lưu Quang Vũ", "location_type": "openaq_station", "latitude": 21.01520, "longitude": 105.79990},
    {"location_key": "openaq_2161306", "location_name": "Minh Khai - Bắc Từ Liêm", "location_type": "openaq_station", "latitude": 21.05000, "longitude": 105.74000},
    {"location_key": "openaq_3276359", "location_name": "CMT8", "location_type": "openaq_station", "latitude": 10.78533, "longitude": 106.67029},
    {"location_key": "openaq_4946812", "location_name": "Công viên Nhân Chính - Khuất Duy Tiến", "location_type": "openaq_station", "latitude": 21.00310, "longitude": 105.79470},
    {"location_key": "openaq_4946813", "location_name": "Bạch Mai - Giải Phóng - ĐHBK", "location_type": "openaq_station", "latitude": 21.00520, "longitude": 105.84180},
    {"location_key": "openaq_6123215", "location_name": "OceanPark", "location_type": "openaq_station", "latitude": 20.99330, "longitude": 105.94410},
]

# ============================================================
# SPARK
# ============================================================

spark = (
    SparkSession.builder
    .appName("OpenMeteo-Bronze-Initial-Load")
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
# BRONZE SCHEMA
# ============================================================

BRONZE_SCHEMA = StructType([
    StructField("location_key", StringType(), False),
    StructField("location_name", StringType(), False),
    StructField("location_type", StringType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False),

    # API timestamp string in GMT/UTC
    StructField("time_utc", StringType(), False),

    # Weather variables
    StructField("temperature_2m", DoubleType(), True),
    StructField("relative_humidity_2m", DoubleType(), True),
    StructField("dew_point_2m", DoubleType(), True),
    StructField("precipitation", DoubleType(), True),
    StructField("wind_speed_10m", DoubleType(), True),
    StructField("wind_direction_10m", DoubleType(), True),
    StructField("surface_pressure", DoubleType(), True),
    StructField("cloud_cover", DoubleType(), True),

    # API/pipeline metadata
    StructField("model", StringType(), False),
    StructField("ingested_at_utc", StringType(), False),
    StructField("source", StringType(), False),
])

# ============================================================
# DATE HELPERS
# ============================================================

def get_cutoff_utc():
    """Đầu ngày hôm nay theo giờ Việt Nam, chuyển sang UTC."""
    vn_tz = ZoneInfo("Asia/Ho_Chi_Minh")
    today_vn = datetime.now(vn_tz).date()

    cutoff_vn = datetime.combine(
        today_vn,
        datetime.min.time(),
        tzinfo=vn_tz,
    )

    return cutoff_vn.astimezone(timezone.utc)



def split_date_windows(start_date, end_date, window_days=365):
    """
    Chia khoang ngay thanh cac window khong chong lap.
    Chap nhan start_date/end_date la str hoac datetime.date.
    """
    from datetime import datetime, date, timedelta

    def to_date(value):
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        if isinstance(value, str):
            return datetime.strptime(value, "%Y-%m-%d").date()
        raise TypeError(
            f"Ngay khong hop le: {value!r}, type={type(value).__name__}"
        )

    current_date = to_date(start_date)
    final_date = to_date(end_date)

    if current_date > final_date:
        raise ValueError(
            f"start_date ({current_date}) > end_date ({final_date})"
        )

    windows = []

    while current_date <= final_date:
        window_end = min(
            current_date + timedelta(days=window_days - 1),
            final_date
        )

        windows.append((
            current_date.strftime("%Y-%m-%d"),
            window_end.strftime("%Y-%m-%d")
        ))

        current_date = window_end + timedelta(days=1)

    return windows



# ============================================================
# API REQUEST
# ============================================================

def request_weather(location, start_date, end_date):
    params = {
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "start_date": start_date,
        "end_date": end_date,
        "hourly": ",".join(HOURLY_VARIABLES),
        "models": MODEL,
        "timezone": "GMT",
        "wind_speed_unit": "ms",
    }

    max_retry = 5

    for attempt in range(max_retry):
        try:
            response = requests.get(
                API_URL,
                params=params,
                timeout=120,
            )

            if response.status_code == 429:
                wait_seconds = min(60, 5 * (attempt + 1))
                print(f"      Rate limited. Wait {wait_seconds}s...")
                time.sleep(wait_seconds)
                continue

            response.raise_for_status()
            data = response.json()

            if data.get("error"):
                raise RuntimeError(
                    f"Open-Meteo API error: {data.get('reason')}"
                )

            return data

        except (requests.RequestException, ValueError) as exc:
            if attempt == max_retry - 1:
                raise

            wait_seconds = 3 * (attempt + 1)
            print(f"      Request failed: {exc}")
            print(f"      Retry in {wait_seconds}s...")
            time.sleep(wait_seconds)

    raise RuntimeError("Open-Meteo request failed after retries.")


# ============================================================
# TRANSFORM API RESPONSE
# ============================================================

def transform_response(location, data, cutoff_utc):
    hourly = data.get("hourly", {})
    times = hourly.get("time", [])

    ingested_at = datetime.now(timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    rows = []

    for i, timestamp in enumerate(times):
        time_datetime = datetime.fromisoformat(
            timestamp
        ).replace(tzinfo=timezone.utc)

        if time_datetime >= cutoff_utc:
            continue

        row = {
            "location_key": location["location_key"],
            "location_name": location["location_name"],
            "location_type": location["location_type"],
            "latitude": float(location["latitude"]),
            "longitude": float(location["longitude"]),
            "time_utc": time_datetime.strftime("%Y-%m-%dT%H:%M"),
            "model": MODEL,
            "ingested_at_utc": ingested_at,
            "source": "open_meteo_historical_weather",
        }

        # Giữ nguyên phần đọc các biến khí tượng bên dưới.

        for variable in HOURLY_VARIABLES:
            values = hourly.get(variable, [])
            value = values[i] if i < len(values) else None

            row[variable] = (
                float(value) if value is not None else None
            )

        rows.append(row)

    return rows


# ============================================================
# WRITE BRONZE
# ============================================================

first_write = True


def write_rows(rows):
    global first_write

    if not rows:
        return

    df = spark.createDataFrame(rows, schema=BRONZE_SCHEMA)

    # Initial Load: overwrite only on the first successful write.
    # Remaining batches append to the same Delta table.
    write_mode = "overwrite" if first_write else "append"

    (
        df.write
        .format("delta")
        .mode(write_mode)
        .partitionBy("location_type")
        .save(BRONZE_PATH)
    )

    first_write = False


# ============================================================
# LOAD ONE LOCATION
# ============================================================

def load_location(location, end_date, cutoff_utc):
    print()
    print("=" * 75)
    print(
        f"Location: {location['location_name']} | "
        f"Key: {location['location_key']}"
    )
    print(
        f"Coordinates: "
        f"{location['latitude']}, {location['longitude']}"
    )
    print(f"From: {START_DATE}")
    print(f"To:   {end_date}")
    print("=" * 75)

    total_rows = 0

    for window_number, (date_from, date_to) in enumerate(
        split_date_windows(START_DATE, end_date),
        start=1,
    ):
        print()
        print(
            f"Window {window_number}: "
            f"{date_from} -> {date_to}"
        )

        data = request_weather(
            location=location,
            start_date=date_from,
            end_date=date_to,
        )

        rows = transform_response(location, data, cutoff_utc)

        print(f"   Rows returned: {len(rows):,}")

        if rows:
            write_rows(rows)

        total_rows += len(rows)

        # Avoid sending requests too quickly.
        time.sleep(0.3)

    print(
        f"Completed {location['location_key']}: "
        f"{total_rows:,} rows"
    )

    return total_rows


# ============================================================
# MAIN
# ============================================================

def main():
    global first_write

    cutoff_utc = get_cutoff_utc()
    end_date = cutoff_utc.date()

    print("Cutoff UTC:", cutoff_utc.isoformat())

    print()
    print("=" * 75)
    print("Open-Meteo Bronze Initial Load")
    print("=" * 75)
    print(f"Bronze path: {BRONZE_PATH}")
    print(f"Model: {MODEL}")
    print(f"Start date: {START_DATE}")
    print(f"End date:   {end_date}")
    print(f"Locations:  {len(LOCATIONS)}")
    print(f"Variables:  {len(HOURLY_VARIABLES)}")
    print("=" * 75)

    if len(LOCATIONS) != 69:
        raise RuntimeError(
            f"Expected 69 locations but found {len(LOCATIONS)}"
        )

    grand_total = 0

    for index, location in enumerate(LOCATIONS, start=1):
        print()
        print(f"[{index}/{len(LOCATIONS)}]")

        try:
            count = load_location(location, end_date, cutoff_utc)
            grand_total += count

        except Exception as exc:
            print()
            print(f"ERROR at {location['location_key']}:")
            print(exc)
            print("Stopping Initial Load.")
            raise

    print()
    print("=" * 75)
    print("INITIAL LOAD COMPLETED")
    print(f"Total rows: {grand_total:,}")
    print(f"Bronze path: {BRONZE_PATH}")
    print("=" * 75)


if __name__ == "__main__":
    try:
        main()
    finally:
        spark.stop()
