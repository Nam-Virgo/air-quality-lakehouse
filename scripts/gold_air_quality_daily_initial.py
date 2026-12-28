# Tổng hợp PM2.5 theo từng địa điểm và ngày Việt Nam.
import time

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import functions as F

from gold_air_quality_hourly_initial import GOLD_PATH, create_spark

DAILY_PATH = "s3a://air-quality/gold/air_quality_daily"
HOURS_PER_DAY = 24
COLUMNS = ["location_key", "date_vn", "hour_vn", "pm2_5"]


def build_daily(hourly):
    daily = hourly.groupBy("location_key", "date_vn").agg(
        F.count("*").alias("hours_in_gold"),
        F.countDistinct("hour_vn").alias("_distinct_hours"),
        F.min("hour_vn").alias("_first_hour"),
        F.max("hour_vn").alias("_last_hour"),
        F.count("pm2_5").alias("hours_with_pm25"),
        F.avg("pm2_5").alias("pm25_avg"),
    )
    # Ngày không có PM2.5 thì avg trả NULL; PM2.5 bằng 0 vẫn được tính.
    return (
        daily.withColumn("hours_expected", F.lit(HOURS_PER_DAY))
        .withColumn("hours_missing_in_gold", F.col("hours_expected") - F.col("hours_in_gold"))
        .withColumn("hours_missing_pm25", F.col("hours_expected") - F.col("hours_with_pm25"))
        .withColumn("pm25_coverage", F.col("hours_with_pm25") / F.col("hours_expected"))
        .withColumn("pm25_complete_day", F.col("hours_with_pm25") == F.col("hours_expected"))
    )


def check_daily(daily):
    invalid = (
        F.col("location_key").isNull()
        | (F.length(F.trim("location_key")) == 0)
        | F.col("date_vn").isNull()
        | (F.col("hours_in_gold") != F.col("_distinct_hours"))
        | (F.col("_first_hour") < 0)
        | (F.col("_last_hour") >= HOURS_PER_DAY)
    )
    stats = daily.agg(
        F.count("*").alias("rows"),
        F.countDistinct("location_key").alias("locations"),
        F.min("date_vn").alias("first_date"),
        F.max("date_vn").alias("last_date"),
        F.count(F.when(invalid, 1)).alias("invalid"),
        F.count(F.when(F.col("pm25_complete_day"), 1)).alias("complete"),
        F.count(F.when(F.col("hours_with_pm25") == 0, 1)).alias("no_pm25"),
    ).first()
    if not stats["rows"] or stats["invalid"]:
        raise RuntimeError(
            f"Gold theo ngày rỗng hoặc có {stats['invalid']} nhóm lỗi khóa/ngày/giờ. Chưa ghi bảng."
        )
    print("Số dòng địa điểm-ngày:", stats["rows"])
    print("Số địa điểm:", stats["locations"])
    print("Khoảng ngày Việt Nam:", stats["first_date"], "đến", stats["last_date"])
    print("Số dòng đủ 24 giờ PM2.5:", stats["complete"])
    print("Số dòng có từ 1 đến 23 giờ PM2.5:", stats["rows"] - stats["complete"] - stats["no_pm25"])
    print("Số dòng không có giờ PM2.5 nào:", stats["no_pm25"])


def main():
    started = time.perf_counter()
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    daily = None
    try:
        version = DeltaTable.forPath(spark, GOLD_PATH).history(1).select("version").first()["version"]
        print("Phiên bản Gold theo giờ đang đọc:", version)
        hourly = spark.read.format("delta").option("versionAsOf", version).load(GOLD_PATH).select(*COLUMNS)
        daily = build_daily(hourly).persist(StorageLevel.DISK_ONLY)
        check_daily(daily)

        # Tổng hợp lại để phản ánh cả những ngày cũ đã được sửa trong Gold theo giờ.
        (
            daily.drop("_distinct_hours", "_first_hour", "_last_hour")
            .coalesce(4).write.format("delta").mode("overwrite")
            .option("overwriteSchema", "true").save(DAILY_PATH)
        )
        print("ĐÃ HOÀN THÀNH GOLD THEO NGÀY")
        print("Đường dẫn:", DAILY_PATH)
        print(f"Tổng thời gian: {time.perf_counter() - started:.1f} giây")
    finally:
        if daily is not None:
            daily.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
