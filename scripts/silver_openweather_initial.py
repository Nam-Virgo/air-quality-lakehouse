# ============================================================
# OpenWeather Silver - Initial
# Tạo đủ các giờ trong khoảng min-max của từng địa điểm.
# Giá trị âm/NaN/vô cực chuyển NULL; không nội suy hay điền bằng 0.
# ============================================================

import os
import time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark import StorageLevel
from delta.tables import DeltaTable

BRONZE_PATH = "s3a://air-quality/bronze/openweather_air_pollution"
SILVER_PATH = "s3a://air-quality/silver/openweather_air_pollution"
OUTPUT_FILES = 4
POLLUTANTS = ["co", "no", "no2", "o3", "so2", "pm2_5", "pm10", "nh3"]
LOCATION_COLUMNS = ["location_name", "location_type", "latitude", "longitude"]
BRONZE_COLUMNS = [
    "location_key", *LOCATION_COLUMNS, "time_utc", "aqi", *POLLUTANTS,
    "ingested_at_utc", "source",
]

# ============================================================
# 1. SPARK
# ============================================================

def create_spark():
    builder = (
        SparkSession.builder
        .appName("OpenWeather-Silver")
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
# 2. CHUẨN HÓA BRONZE
# ============================================================


def read_bronze(spark):
    version = DeltaTable.forPath(spark, BRONZE_PATH).history(1).select("version").first()["version"]
    print("Phiên bản Bronze đang đọc:", version)
    return spark.read.format("delta").option("versionAsOf", version).load(BRONZE_PATH)


def transform_bronze(df):
    missing = sorted(set(BRONZE_COLUMNS) - set(df.columns))
    if missing:
        raise ValueError(f"Bronze thiếu cột: {missing}")

    df = df.select(*BRONZE_COLUMNS).withColumn(
        "timestamp_utc",
        F.coalesce(
            F.try_to_timestamp("time_utc", F.lit("yyyy-MM-dd HH:mm")),
            F.try_to_timestamp("time_utc", F.lit("yyyy-MM-dd'T'HH:mm")),
        ),
    ).withColumn("invalid_value_count", F.lit(0))

    for name in POLLUTANTS:
        value = F.col(name)
        invalid = (value < 0) | F.isnan(value) | (F.abs(value) == F.lit(float("inf")))
        df = df.withColumn(
            "invalid_value_count",
            F.col("invalid_value_count") + F.when(invalid, 1).otherwise(0),
        ).withColumn(name, F.when(invalid, F.lit(None).cast("double")).otherwise(value))

    # AQI này là chỉ số 1-5 của OpenWeather, không phải US AQI hay VN AQI.
    df = df.withColumn("aqi_quality_ok", F.coalesce(F.col("aqi").between(1, 5), F.lit(False)))
    df = df.withColumn("aqi", F.when(F.col("aqi_quality_ok"), F.col("aqi")))
    return df.withColumn("_has_record", F.lit(True))


def validate_keys(df):
    invalid = (
        F.col("location_key").isNull() | (F.length(F.trim("location_key")) == 0)
        | F.col("timestamp_utc").isNull() | (F.minute("timestamp_utc") != 0)
        | F.col("latitude").isNull() | F.col("longitude").isNull()
        | ~F.col("latitude").between(-90.0, 90.0)
        | ~F.col("longitude").between(-180.0, 180.0)
    )
    if not df.take(1):
        raise RuntimeError("Bronze rỗng; chưa ghi Silver.")
    if df.filter(invalid).take(1):
        df.filter(invalid).select("location_key", "time_utc", "latitude", "longitude").show(10, False)
        raise RuntimeError("Có khóa, thời gian hoặc tọa độ lỗi; chưa ghi Silver.")
    duplicates = df.groupBy("location_key", "timestamp_utc").count().filter(F.col("count") > 1)
    if duplicates.take(1):
        duplicates.show(10, False)
        raise RuntimeError("Trùng địa điểm và giờ trong Bronze; chưa ghi Silver.")


# ============================================================
# 3. TẠO TRỤC GIỜ VÀ CỜ CHẤT LƯỢNG
# ============================================================


def get_bounds(df):
    return df.groupBy("location_key").agg(
        F.min("timestamp_utc").alias("_start_utc"),
        F.max("timestamp_utc").alias("_end_utc"),
    )


def build_silver(df, bounds):
    # Chỉ sinh giờ trong phạm vi đã có dữ liệu của địa điểm.
    grid = bounds.filter(F.col("_start_utc") <= F.col("_end_utc")).select(
        "location_key",
        F.explode(F.sequence("_start_utc", "_end_utc", F.expr("INTERVAL 1 HOUR"))).alias("timestamp_utc"),
    )

    # Dùng thông tin địa điểm mới nhất để bổ sung cho dòng giờ thiếu.
    window = Window.partitionBy("location_key").orderBy(
        F.col("timestamp_utc").desc(), F.col("ingested_at_utc").desc(),
    )
    locations = (
        df.withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .select("location_key", *[F.col(c).alias("_" + c) for c in LOCATION_COLUMNS])
    )
    result = grid.join(locations, "location_key", "left").join(
        df, ["location_key", "timestamp_utc"], "left",
    )
    for name in LOCATION_COLUMNS:
        result = result.withColumn(name, F.coalesce(F.col(name), F.col("_" + name))).drop("_" + name)

    result = result.withColumn("is_missing_record", F.col("_has_record").isNull())
    result = result.withColumn("time_utc", F.coalesce("time_utc", F.date_format("timestamp_utc", "yyyy-MM-dd HH:mm")))
    result = result.withColumn("source", F.coalesce("source", F.lit("openweather_air_pollution")))
    result = result.withColumn("aqi_quality_ok", F.coalesce("aqi_quality_ok", F.lit(False)))

    missing_count = F.lit(0)
    for name in POLLUTANTS:
        missing_count = missing_count + F.when(F.col(name).isNull(), 1).otherwise(0)
    result = result.withColumn("missing_value_count", missing_count)
    result = result.withColumn(
        "pollution_quality_ok",
        ~F.col("is_missing_record") & (F.col("missing_value_count") == 0) & F.col("aqi_quality_ok"),
    )
    result = result.withColumn("date_vn", F.to_date(F.from_utc_timestamp("timestamp_utc", "Asia/Ho_Chi_Minh")))
    result = result.withColumn("hour_vn", F.hour(F.from_utc_timestamp("timestamp_utc", "Asia/Ho_Chi_Minh")))

    # Dòng sinh thêm không có ingested_at_utc hoặc invalid_value_count từ nguồn.
    return result.select(
        *BRONZE_COLUMNS, "timestamp_utc", "date_vn", "hour_vn",
        "is_missing_record", "invalid_value_count", "missing_value_count",
        "aqi_quality_ok", "pollution_quality_ok",
    )


def print_summary(df):
    summary = df.agg(
        F.count("*").alias("rows"),
        F.countDistinct("location_key").alias("locations"),
        F.sum(F.when(F.col("is_missing_record"), 1).otherwise(0)).alias("missing_rows"),
        F.sum(F.when(~F.col("pollution_quality_ok"), 1).otherwise(0)).alias("flagged_rows"),
        F.min("timestamp_utc").alias("first_utc"),
        F.max("timestamp_utc").alias("last_utc"),
    ).first()
    print("Số dòng Silver:", summary["rows"])
    print("Số địa điểm:", summary["locations"])
    print("Số dòng giờ thiếu được tạo thêm:", summary["missing_rows"])
    print("Số dòng chưa đạt kiểm tra chất lượng:", summary["flagged_rows"])
    print("Thời gian đầu UTC:", summary["first_utc"])
    print("Thời gian cuối UTC:", summary["last_utc"])
    return summary


# ============================================================
# 4. MAIN
# ============================================================


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    prepared, silver = None, None
    started = time.perf_counter()
    try:
        prepared = transform_bronze(read_bronze(spark)).persist(StorageLevel.MEMORY_AND_DISK)
        validate_keys(prepared)
        silver = build_silver(prepared, get_bounds(prepared)).persist(StorageLevel.MEMORY_AND_DISK)
        print_summary(silver)
        (
            silver.coalesce(OUTPUT_FILES).write.format("delta")
            .mode("overwrite").option("overwriteSchema", "true").save(SILVER_PATH)
        )
        print("\nĐÃ HOÀN THÀNH SILVER OPENWEATHER INITIAL")
        print("Đường dẫn:", SILVER_PATH)
        print(f"Tổng thời gian: {time.perf_counter() - started:.1f} giây")
    finally:
        if silver is not None:
            silver.unpersist()
        if prepared is not None:
            prepared.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
