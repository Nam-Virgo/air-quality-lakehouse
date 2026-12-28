# Gold theo giờ: ghép ô nhiễm OpenWeather với khí tượng lịch sử Open-Meteo.
import os
import time

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

POLLUTION_PATH = "s3a://air-quality/silver/openweather_air_pollution"
WEATHER_PATH = "s3a://air-quality/silver/open_meteo_weather"
GOLD_PATH = "s3a://air-quality/gold/air_quality_hourly"
OUTPUT_FILES = 4
KEY = ["location_key", "timestamp_utc"]
POLLUTION_COLUMNS = [
    *KEY, "location_name", "location_type", "latitude", "longitude",
    "aqi", "co", "no", "no2", "o3", "so2", "pm2_5", "pm10", "nh3",
    "is_missing_record", "aqi_quality_ok", "pollution_quality_ok",
]
WEATHER_COLUMNS = [
    "temperature_2m", "relative_humidity_2m", "dew_point_2m",
    "precipitation", "wind_speed_10m", "wind_direction_10m",
    "surface_pressure", "cloud_cover",
]


def create_spark():
    builder = (
        SparkSession.builder
        .appName("Gold-Air-Quality-Hourly")
        # Dùng shuffle join để tránh đưa cả bảng khí tượng lên heap.
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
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


def read_silver(spark, path, columns):
    version = DeltaTable.forPath(spark, path).history(1).select("version").first()["version"]
    print(f"Đọc Silver: {path} (phiên bản {version})")
    df = spark.read.format("delta").option("versionAsOf", version).load(path)
    missing = sorted(set(columns) - set(df.columns))
    if missing:
        raise RuntimeError(f"{path} thiếu cột: {', '.join(missing)}")
    return df.select(*columns)


def check_keys(df, name):
    bad_key = (
        F.col("location_key").isNull()
        | (F.length(F.trim("location_key")) == 0)
        | F.col("timestamp_utc").isNull()
        | (F.col("timestamp_utc") != F.date_trunc("hour", "timestamp_utc"))
    )
    if df.filter(bad_key).take(1):
        raise RuntimeError(f"{name} có khóa địa điểm hoặc mốc giờ không hợp lệ.")
    duplicates = df.groupBy(*KEY).count().filter(F.col("count") > 1)
    if duplicates.take(1):
        duplicates.show(10, truncate=False)
        raise RuntimeError(f"{name} trùng khóa địa điểm và giờ.")


def build_gold(pollution, weather):
    # Giữ mọi giờ từ OpenWeather, kể cả giờ thiếu ô nhiễm hoặc khí tượng.
    weather = weather.withColumn("has_weather_record", F.lit(True))
    gold = pollution.join(weather, KEY, "left").fillna(False, ["has_weather_record"])
    time_vn = F.from_utc_timestamp("timestamp_utc", "Asia/Ho_Chi_Minh")
    return (
        gold.withColumn("date_utc", F.to_date("timestamp_utc"))
        .withColumn("date_vn", F.to_date(time_vn))
        .withColumn("hour_vn", F.hour(time_vn))
    )


def count_if(condition, name):
    return F.count(F.when(condition, 1)).alias(name)


def check_gold(gold, input_rows):
    result = gold.agg(
        F.count("*").alias("rows"),
        F.countDistinct("location_key").alias("locations"),
        F.min("timestamp_utc").alias("first_utc"),
        F.max("timestamp_utc").alias("last_utc"),
        count_if(F.col("has_weather_record"), "matched"),
        count_if(F.col("has_weather_record") & ~F.coalesce("weather_quality_ok", F.lit(False)), "bad_weather"),
        count_if(F.col("is_missing_record"), "missing_pollution"),
        count_if(F.col("pm2_5").isNull(), "missing_pm25"),
    ).first()

    if input_rows == 0 or result["rows"] != input_rows:
        raise RuntimeError("Số dòng Gold rỗng hoặc không bằng số dòng OpenWeather.")
    print("Số dòng Gold:", result["rows"])
    print("Số địa điểm:", result["locations"])
    print("Khoảng thời gian UTC:", result["first_utc"], "đến", result["last_utc"])
    print(f"Số giờ ghép được khí tượng: {result['matched']} ({result['matched'] / input_rows:.2%})")
    print("Số giờ không ghép được khí tượng:", input_rows - result["matched"])
    print("Số giờ ghép được nhưng khí tượng chưa đạt:", result["bad_weather"])
    print("Số giờ thiếu bản ghi ô nhiễm:", result["missing_pollution"])
    print("Số giờ có PM2.5 là NULL:", result["missing_pm25"])
    if result["matched"] == 0:
        raise RuntimeError("Không ghép được giờ nào; kiểm tra địa điểm và thời gian của hai nguồn.")


def main():
    started = time.perf_counter()
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    gold = None
    try:
        pollution = read_silver(spark, POLLUTION_PATH, POLLUTION_COLUMNS)
        weather = read_silver(spark, WEATHER_PATH, [*KEY, *WEATHER_COLUMNS, "weather_quality_ok"])
        check_keys(pollution, "Silver OpenWeather")
        check_keys(weather, "Silver Open-Meteo")

        # Giữ kết quả ghép trên đĩa để dùng lại khi kiểm tra và ghi Delta.
        gold = build_gold(pollution, weather).persist(StorageLevel.DISK_ONLY)
        check_gold(gold, pollution.count())
        (
            gold.coalesce(OUTPUT_FILES).write.format("delta")
            .mode("overwrite").option("overwriteSchema", "true").save(GOLD_PATH)
        )
        print("ĐÃ HOÀN THÀNH GOLD THEO GIỜ")
        print("Đường dẫn:", GOLD_PATH)
        print(f"Tổng thời gian: {time.perf_counter() - started:.1f} giây")
    finally:
        if gold is not None:
            gold.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
