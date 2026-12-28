# ============================================================
# Open-Meteo Silver
# Chuẩn hóa thời gian và kiểm tra nhẹ; giữ nguyên giá trị nguồn.
# Chạy lại toàn bộ từ Bronze, không gọi API và không sửa Bronze.
# ============================================================

import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel

# ============================================================
# 1. CONFIG
# ============================================================

BRONZE_PATH = "s3a://air-quality/bronze/open_meteo_weather"
SILVER_PATH = "s3a://air-quality/silver/open_meteo_weather"
OUTPUT_FILES = 4

WEATHER_COLUMNS = [
    "temperature_2m", "relative_humidity_2m", "dew_point_2m",
    "precipitation", "wind_speed_10m", "wind_direction_10m",
    "surface_pressure", "cloud_cover",
]
BRONZE_COLUMNS = [
    "location_key", "location_name", "location_type", "latitude", "longitude",
    "time_utc", *WEATHER_COLUMNS, "model", "ingested_at_utc", "source",
]

# ============================================================
# 2. SPARK
# ============================================================


def create_spark():
    builder = (
        SparkSession.builder
        .appName("OpenMeteo-Silver")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.timestampType", "TIMESTAMP_LTZ")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )

    # Nếu không có env, dùng thông tin từ spark-defaults.conf hiện tại.
    access_key = os.getenv("MINIO_ACCESS_KEY") or os.getenv("AWS_ACCESS_KEY_ID")
    secret_key = os.getenv("MINIO_SECRET_KEY") or os.getenv("AWS_SECRET_ACCESS_KEY")
    if access_key:
        builder = builder.config("spark.hadoop.fs.s3a.access.key", access_key)
    if secret_key:
        builder = builder.config("spark.hadoop.fs.s3a.secret.key", secret_key)

    return builder.getOrCreate()


# ============================================================
# 3. TRANSFORM
# ============================================================


def transform_bronze(df):
    missing_columns = sorted(set(BRONZE_COLUMNS) - set(df.columns))
    if missing_columns:
        raise ValueError(f"Bronze thiếu các cột: {missing_columns}")

    # Bronze đã ingest lại với timezone GMT, gió m/s.
    # Chấp nhận cả hai kiểu phân cách thời gian, không đổi đơn vị gió.
    df = df.select(*BRONZE_COLUMNS).withColumn(
        "timestamp_utc",
        F.coalesce(
            F.try_to_timestamp("time_utc", F.lit("yyyy-MM-dd'T'HH:mm")),
            F.try_to_timestamp("time_utc", F.lit("yyyy-MM-dd HH:mm")),
        ),
    ).withColumn(
        "date_vn",
        F.to_date(F.from_utc_timestamp("timestamp_utc", "Asia/Ho_Chi_Minh")),
    ).withColumn(
        "hour_vn",
        F.hour(F.from_utc_timestamp("timestamp_utc", "Asia/Ho_Chi_Minh")),
    )

    # Chỉ đánh dấu: không điền NULL, nội suy hoặc cắt giá trị cực đoan.
    valid = F.lit(True)
    for name in WEATHER_COLUMNS:
        value = F.col(name)
        finite = value.isNotNull() & ~F.isnan(value) & (F.abs(value) != F.lit(float("inf")))
        valid = valid & finite

    for name in ["relative_humidity_2m", "cloud_cover"]:
        valid = valid & F.col(name).between(0.0, 100.0)
    valid = valid & F.col("wind_direction_10m").between(0.0, 360.0)
    for name in ["precipitation", "wind_speed_10m"]:
        valid = valid & (F.col(name) >= 0.0)
    valid = valid & (F.col("surface_pressure") > 0.0)

    # Nhiệt độ/dew point âm vẫn hợp lệ; không áp ngưỡng cao tùy ý.
    return df.withColumn("weather_quality_ok", F.coalesce(valid, F.lit(False)))


# ============================================================
# 4. VALIDATE
# ============================================================


def validate_silver(df):
    invalid_key = (
        F.col("location_key").isNull()
        | (F.length(F.trim("location_key")) == 0)
        | F.col("timestamp_utc").isNull()
        | (F.minute("timestamp_utc") != 0)
        | ~F.col("latitude").between(-90.0, 90.0)
        | ~F.col("longitude").between(-180.0, 180.0)
        | F.col("latitude").isNull() | F.col("longitude").isNull()
        | F.isnan("latitude") | F.isnan("longitude")
    )
    summary = df.agg(
        F.count("*").alias("rows"),
        F.countDistinct("location_key").alias("locations"),
        F.min("timestamp_utc").alias("first_utc"),
        F.max("timestamp_utc").alias("last_utc"),
        F.sum(F.when(invalid_key, 1).otherwise(0)).alias("invalid_key_rows"),
        F.sum(F.when(~F.col("weather_quality_ok"), 1).otherwise(0)).alias("weather_flagged_rows"),
    ).first()

    print("\nSILVER CHECK:", summary.asDict())
    if summary["rows"] == 0:
        raise RuntimeError("Bronze rỗng; không ghi đè Silver.")
    if summary["invalid_key_rows"]:
        df.filter(invalid_key).select("location_key", "time_utc", "latitude", "longitude").show(10, False)
        raise RuntimeError("Có khóa/thời gian/tọa độ lỗi; chưa ghi Silver.")

    duplicates = (
        df.groupBy("location_key", "timestamp_utc")
        .count().filter(F.col("count") > 1)
    )
    if duplicates.limit(1).count():
        duplicates.show(10, False)
        # Không chọn ngẫu nhiên một bản ghi khi nguồn có xung đột.
        raise RuntimeError("Trùng địa điểm-giờ sau parse; cần kiểm tra Bronze trước.")

    return summary


# ============================================================
# 5. MAIN
# ============================================================


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    silver_df = None
    started = time.perf_counter()
    try:
        bronze_df = spark.read.format("delta").load(BRONZE_PATH)
        silver_df = transform_bronze(bronze_df).persist(StorageLevel.MEMORY_AND_DISK)
        summary = validate_silver(silver_df)

        # Full refresh: phản ánh cả dữ liệu cũ được Bronze cập nhật lại.
        # Một lần ghi Delta; chạy lại không append thêm bản ghi trùng.
        (
            silver_df.coalesce(OUTPUT_FILES).write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(SILVER_PATH)
        )

        print("\nSILVER OPEN-METEO COMPLETED")
        print("Rows:", summary["rows"])
        print("Weather flagged rows:", summary["weather_flagged_rows"])
        print("Path:", SILVER_PATH)
        print(f"Total seconds: {time.perf_counter() - started:.1f}")
    finally:
        if silver_df is not None:
            silver_df.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
