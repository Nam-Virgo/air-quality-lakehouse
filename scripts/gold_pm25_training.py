# Tạo tập dữ liệu dự báo PM2.5 trước 1–24 giờ từ Gold theo giờ.
import argparse
import time

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import Window, functions as F

from gold_air_quality_hourly_initial import GOLD_PATH, check_keys, create_spark

TRAINING_PATH = "s3a://air-quality/gold/pm25_training"
VN_TZ = "Asia/Ho_Chi_Minh"
HISTORY_HOURS = 24
MAX_HORIZON = 24
SECONDS_PER_HOUR = 3600


def build_training(hourly, issue_hour_vn, availability_lag_hours):
    timestamp = F.col("timestamp_utc")
    vn_time = F.from_utc_timestamp(timestamp, VN_TZ)

    # Tính theo thời gian thực, không lấy 24 dòng gần nhất nếu chuỗi bị khuyết giờ.
    lag = availability_lag_hours * SECONDS_PER_HOUR
    history = (
        Window.partitionBy("location_key").orderBy(timestamp.cast("long"))
        .rangeBetween(-lag - (HISTORY_HOURS - 1) * SECONDS_PER_HOUR, -lag)
    )
    origins = (
        hourly.withColumn("pm25_avg_24h", F.avg("pm2_5").over(history))
        .withColumn("pm25_hours_24h", F.count("pm2_5").over(history))
        .withColumn(
            "_latest",
            F.max(F.when(F.col("pm2_5").isNotNull(), F.struct(timestamp, F.col("pm2_5"))))
            .over(history),
        )
        .filter(F.hour(vn_time) == issue_hour_vn)
        .select(
            "location_key",
            timestamp.alias("forecast_issued_at_utc"),
            F.col("_latest.timestamp_utc").alias("pm25_latest_timestamp_utc"),
            F.col("_latest.pm2_5").alias("pm25_latest"),
            "pm25_avg_24h", "pm25_hours_24h",
        )
    )

    samples = (
        origins.withColumn("horizon_hours", F.explode(F.sequence(F.lit(1), F.lit(MAX_HORIZON))))
        .withColumn(
            "target_timestamp_utc",
            F.expr("timestampadd(HOUR, horizon_hours, forecast_issued_at_utc)"),
        )
    )
    target_vn = F.from_utc_timestamp("target_timestamp_utc", VN_TZ)
    samples = (
        samples.withColumn("target_date_vn", F.to_date(target_vn))
        .withColumn("target_hour_vn", F.hour(target_vn))
        .withColumn("target_day_of_week_vn", F.dayofweek(target_vn))  # CN=1, thứ Hai=2
        .withColumn("target_month_vn", F.month(target_vn))
    )

    # Ghép đúng giờ đích: nếu giờ đó không có PM2.5, nhãn để NULL rồi loại mẫu.
    labels = hourly.select(
        "location_key",
        timestamp.alias("target_timestamp_utc"),
        F.col("pm2_5").alias("label_pm25"),
    )
    # Chọn lần gần nhất cùng giờ, nằm trước hoặc đúng cutoff đầu vào.
    # Ví dụ lag=9: mốc +15 dùng đích -24h, mốc +16 dùng đích -48h.
    samples = samples.withColumn(
        "_same_hour_offset",
        (F.ceil((F.col("horizon_hours") + F.lit(availability_lag_hours)) / 24) * 24).cast("int"),
    ).withColumn(
        "pm25_same_hour_timestamp_utc",
        F.expr("timestampadd(HOUR, -_same_hour_offset, target_timestamp_utc)"),
    ).drop("_same_hour_offset")
    history_same_hour = hourly.select(
        "location_key",
        timestamp.alias("pm25_same_hour_timestamp_utc"),
        F.col("pm2_5").alias("pm25_same_hour"),
    )
    return (
        samples.join(labels, ["location_key", "target_timestamp_utc"], "left")
        .join(history_same_hour, ["location_key", "pm25_same_hour_timestamp_utc"], "left")
        .withColumn("availability_lag_hours", F.lit(availability_lag_hours))
    )


def check_samples(samples, availability_lag_hours):
    has_label = F.col("label_pm25").isNotNull()
    cutoff = F.expr(f"timestampadd(HOUR, -{availability_lag_hours}, forecast_issued_at_utc)")
    bad_history = (F.col("pm25_latest_timestamp_utc") > cutoff) | (
        F.col("pm25_same_hour_timestamp_utc") > cutoff
    )
    stats = samples.agg(
        F.count("*").alias("total"),
        F.count("label_pm25").alias("labeled"),
        F.count(F.when(has_label & F.col("pm25_same_hour").isNotNull(), 1)).alias("has_same_hour"),
        F.count(F.when(has_label & F.col("pm25_latest").isNull(), 1)).alias("no_history"),
        F.count(F.when(bad_history, 1)).alias("bad_history"),
        F.min(F.when(has_label, F.col("target_timestamp_utc"))).alias("first_target"),
        F.max(F.when(has_label, F.col("target_timestamp_utc"))).alias("last_target"),
    ).first()
    if stats["bad_history"] or not stats["labeled"]:
        raise RuntimeError("Không có mẫu có nhãn hoặc phát hiện lịch sử PM2.5 vượt mốc cho phép.")
    print("Số mẫu trước khi lọc:", stats["total"])
    print("Số mẫu bỏ vì thiếu nhãn PM2.5:", stats["total"] - stats["labeled"])
    print("Số mẫu có nhãn được giữ:", stats["labeled"])
    print("Số mẫu có nhãn và có PM2.5 cùng giờ:", stats["has_same_hour"])
    print("Số mẫu có nhãn nhưng thiếu toàn bộ lịch sử PM2.5:", stats["no_history"])
    print("Khoảng giờ đích UTC:", stats["first_target"], "đến", stats["last_target"])


def main():
    parser = argparse.ArgumentParser(description="Tạo tập train dự báo PM2.5 theo giờ.")
    parser.add_argument("--issue-hour-vn", type=int, default=8, choices=range(24),
                        help="Giờ phát dự báo mỗi ngày theo giờ Việt Nam (mặc định: 8).")
    parser.add_argument("--availability-lag-hours", type=int, default=1,
                        help="Độ trễ giả định của PM2.5 (mặc định: 1 giờ).")
    args = parser.parse_args()
    if args.availability_lag_hours < 0:
        parser.error("--availability-lag-hours phải lớn hơn hoặc bằng 0.")

    started = time.perf_counter()
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    samples = None
    try:
        version = DeltaTable.forPath(spark, GOLD_PATH).history(1).select("version").first()["version"]
        print("Phiên bản Gold theo giờ đang đọc:", version)
        print("Giờ phát dự báo Việt Nam:", args.issue_hour_vn)
        print("Độ trễ PM2.5 giả định (giờ):", args.availability_lag_hours)
        hourly = (
            spark.read.format("delta").option("versionAsOf", version).load(GOLD_PATH)
            .select("location_key", "timestamp_utc", "pm2_5")
        )
        check_keys(hourly, "Gold theo giờ")
        samples = build_training(hourly, args.issue_hour_vn, args.availability_lag_hours)
        samples = samples.persist(StorageLevel.DISK_ONLY)
        check_samples(samples, args.availability_lag_hours)

        (
            samples.filter(F.col("label_pm25").isNotNull()).coalesce(4)
            .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
            .save(TRAINING_PATH)
        )
        print("ĐÃ HOÀN THÀNH TẬP TRAIN PM2.5")
        print("Đường dẫn:", TRAINING_PATH)
        print(f"Tổng thời gian: {time.perf_counter() - started:.1f} giây")
    finally:
        if samples is not None:
            samples.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
