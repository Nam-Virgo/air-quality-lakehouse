# ============================================================
# OpenAQ Silver - Initial
# Giữ dạng dài: sensor - khoảng thời gian - giá trị.
# Không tự sinh giờ thiếu và không tính tỷ lệ coverage.
# ============================================================

import os
import time
from pyspark.sql import SparkSession, functions as F
from pyspark import StorageLevel
from delta.tables import DeltaTable

BRONZE_PATH = "s3a://air-quality/bronze/air_quality"
SILVER_PATH = "s3a://air-quality/silver/openaq_air_quality"
OUTPUT_FILES = 4
BRONZE_COLUMNS = [
    "location_id", "sensor_id", "parameter", "unit",
    "datetime_from_utc", "datetime_from_local", "datetime_to_utc", "datetime_to_local",
    "value", "coverage_expected", "coverage_observed", "ingested_at_utc", "source",
]

SILVER_COLUMNS = [
    "location_id", "location_key", "sensor_id",
    "parameter", "unit", "value",
    "timestamp_from_utc", "timestamp_to_utc", "date_vn", "hour_vn",
    "measurement_quality_ok", "coverage_expected", "coverage_observed",
    "ingested_at_utc", "source",
]


def select_silver_columns(df):
    return df.select(*SILVER_COLUMNS)


# ============================================================
# 1. SPARK
# ============================================================

def create_spark():
    builder = (
        SparkSession.builder
        .appName("OpenAQ-Silver")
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
# 2. CHUẨN HÓA
# ============================================================


def read_bronze(spark):
    version = DeltaTable.forPath(spark, BRONZE_PATH).history(1).select("version").first()["version"]
    print("Phiên bản Bronze đang đọc:", version)
    return spark.read.format("delta").option("versionAsOf", version).load(BRONZE_PATH)


def finite_nonnegative(name):
    value = F.col(name)
    return F.coalesce(
        value.isNotNull() & ~F.isnan(value) & (F.abs(value) != F.lit(float("inf"))) & (value >= 0),
        F.lit(False),
    )


def transform_bronze(df):
    missing = sorted(set(BRONZE_COLUMNS) - set(df.columns))
    if missing:
        raise ValueError(f"Bronze thiếu cột: {missing}")

    df = df.select(*BRONZE_COLUMNS)
    df = df.withColumn("parameter_raw", F.col("parameter"))
    df = df.withColumn("unit_raw", F.col("unit"))
    df = df.withColumn("value_raw", F.col("value"))
    df = df.withColumn("parameter", F.lower(F.trim("parameter")))
    df = df.withColumn(
        "parameter", F.when(F.col("parameter") == "pm25", F.lit("pm2_5")).otherwise(F.col("parameter")),
    )
    df = df.withColumn(
        "parameter_quality_ok",
        F.coalesce(F.col("parameter").isin("co", "no2", "o3", "pm10", "pm2_5", "so2"), F.lit(False)),
    )

    # Chỉ chuẩn hóa các cách viết cùng đơn vị, không đổi mg/m³ hoặc ppm sang µg/m³.
    df = df.withColumn(
        "unit_quality_ok",
        F.coalesce(F.lower(F.trim("unit")).isin("µg/m³", "μg/m³", "ug/m3", "µg/m3", "μg/m3"), F.lit(False)),
    )
    df = df.withColumn("unit", F.when(F.col("unit_quality_ok"), F.lit("µg/m³")).otherwise(F.col("unit")))
    df = df.withColumn("value_quality_ok", finite_nonnegative("value"))
    df = df.withColumn("value", F.when(F.col("value_quality_ok"), F.col("value")))

    # Parse UTC có Z hoặc offset; giữ nguyên chuỗi thời gian nguồn để đối chiếu.
    df = df.withColumn("timestamp_from_utc", F.try_to_timestamp("datetime_from_utc"))
    df = df.withColumn("timestamp_to_utc", F.try_to_timestamp("datetime_to_utc"))
    df = df.withColumn(
        "period_hours",
        (F.col("timestamp_to_utc").cast("long") - F.col("timestamp_from_utc").cast("long")) / 3600.0,
    )
    df = df.withColumn(
        "is_hour_aligned",
        F.coalesce(
            (F.col("timestamp_from_utc") == F.date_trunc("HOUR", "timestamp_from_utc"))
            & (F.col("timestamp_to_utc") == F.date_trunc("HOUR", "timestamp_to_utc")), F.lit(False),
        ),
    )
    df = df.withColumn(
        "period_quality_ok", F.coalesce((F.col("period_hours") == 1.0) & F.col("is_hour_aligned"), F.lit(False)),
    )
    # observed > expected không tự động bị coi là lỗi, không chia để tạo phần trăm.
    df = df.withColumn("coverage_counts_ok", finite_nonnegative("coverage_expected") & finite_nonnegative("coverage_observed"))
    df = df.withColumn(
        "measurement_quality_ok",
        F.col("value_quality_ok") & F.col("unit_quality_ok") & F.col("parameter_quality_ok") & F.col("period_quality_ok"),
    )
    df = df.withColumn("location_key", F.concat(F.lit("openaq_"), F.col("location_id").cast("string")))
    df = df.withColumn("date_vn", F.to_date(F.from_utc_timestamp("timestamp_from_utc", "Asia/Ho_Chi_Minh")))
    df = df.withColumn("hour_vn", F.hour(F.from_utc_timestamp("timestamp_from_utc", "Asia/Ho_Chi_Minh")))
    return df


# ============================================================
# 3. KIỂM TRA
# ============================================================


def validate_silver(df):
    if not df.take(1):
        raise RuntimeError("Không có dữ liệu OpenAQ; chưa ghi Silver.")
    invalid = (
        F.col("sensor_id").isNull() | (F.col("sensor_id") <= 0)
        | F.col("location_id").isNull() | (F.col("location_id") <= 0)
        | F.col("timestamp_from_utc").isNull()
    )
    if df.filter(invalid).take(1):
        df.filter(invalid).select("sensor_id", "location_id", "datetime_from_utc").show(10, False)
        raise RuntimeError("Có khóa hoặc thời gian bắt đầu lỗi; chưa ghi Silver.")
    duplicates = df.groupBy("sensor_id", "timestamp_from_utc").count().filter(F.col("count") > 1)
    if duplicates.take(1):
        duplicates.show(10, False)
        raise RuntimeError("Có sensor trùng thời gian bắt đầu; cần kiểm tra Bronze.")

    summary = df.agg(
        F.count("*").alias("rows"), F.countDistinct("sensor_id").alias("sensors"),
        F.countDistinct("location_id").alias("locations"),
        F.min("timestamp_from_utc").alias("first_utc"), F.max("timestamp_from_utc").alias("last_utc"),
        *[F.sum(F.when(~F.col(c), 1).otherwise(0)).alias(c) for c in [
            "value_quality_ok", "unit_quality_ok", "parameter_quality_ok", "period_quality_ok", "coverage_counts_ok", "measurement_quality_ok",
        ]],
    ).first()
    print("Số dòng đang xử lý:", summary["rows"])
    print("Số sensor:", summary["sensors"])
    print("Số trạm:", summary["locations"])
    print("Thời gian đầu UTC:", summary["first_utc"])
    print("Thời gian cuối UTC:", summary["last_utc"])
    print("Số dòng giá trị lỗi hoặc thiếu:", summary["value_quality_ok"])
    print("Số dòng đơn vị chưa hỗ trợ:", summary["unit_quality_ok"])
    print("Số dòng chất ô nhiễm chưa hỗ trợ:", summary["parameter_quality_ok"])
    print("Số dòng khoảng thời gian chưa đúng một giờ tròn:", summary["period_quality_ok"])
    print("Số dòng bộ đếm coverage lỗi hoặc thiếu:", summary["coverage_counts_ok"])
    print("Số dòng chưa đạt kiểm tra phép đo:", summary["measurement_quality_ok"])
    return summary


# ============================================================
# 4. MAIN
# ============================================================


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    silver = None
    started = time.perf_counter()
    try:
        silver = transform_bronze(read_bronze(spark)).persist(StorageLevel.MEMORY_AND_DISK)
        validate_silver(silver)
        (
            select_silver_columns(silver).coalesce(OUTPUT_FILES).write.format("delta")
            .mode("overwrite").option("overwriteSchema", "true").save(SILVER_PATH)
        )
        print("\nĐÃ HOÀN THÀNH SILVER OPENAQ INITIAL")
        print("Đường dẫn:", SILVER_PATH)
        print(f"Tổng thời gian: {time.perf_counter() - started:.1f} giây")
    finally:
        if silver is not None:
            silver.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
