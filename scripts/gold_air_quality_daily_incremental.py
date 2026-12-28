# Cập nhật Gold theo ngày sau khi Gold theo giờ đã chạy xong.
import argparse
import time
from datetime import date

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import functions as F

from gold_air_quality_daily_initial import COLUMNS, DAILY_PATH, GOLD_PATH, build_daily, check_daily, create_spark

# Đọc lại 8 ngày trước ngày cuối để bao phủ cửa sổ 7 ngày UTC của hourly.
OVERLAP_DAYS = 8
KEY = ["location_key", "date_vn"]


def select_hours(hourly, current, from_date):
    bounds = current.groupBy("location_key").agg(
        F.date_sub(F.max("date_vn"), OVERLAP_DAYS).alias("_start_vn")
    )
    hours = hourly.join(bounds, "location_key", "left")
    start = F.col("_start_vn")
    if from_date is not None:
        # Chỉ mở rộng cửa sổ; không bỏ qua ngày cập nhật thường lệ.
        start = F.when(start.isNotNull(), F.least(start, F.lit(from_date)))
    # Địa điểm mới chưa có mốc daily: lấy toàn bộ dữ liệu của địa điểm đó.
    return hours.filter(start.isNull() | (F.col("date_vn") >= start)).drop("_start_vn")


def merge_daily(target, batch):
    changed = " OR ".join(
        f"NOT (d.`{name}` <=> s.`{name}`)" for name in batch.columns if name not in KEY
    )
    (
        target.alias("d")
        .merge(batch.alias("s"), "d.location_key = s.location_key AND d.date_vn = s.date_vn")
        .whenMatchedUpdateAll(condition=changed)
        .whenNotMatchedInsertAll()
        .execute()
    )


def main():
    parser = argparse.ArgumentParser(description="Cập nhật Gold PM2.5 theo ngày Việt Nam.")
    parser.add_argument(
        "--from-date-vn",
        type=date.fromisoformat,
        help="Mở rộng cửa sổ từ ngày Việt Nam YYYY-MM-DD khi hourly được sửa lịch sử.",
    )
    args = parser.parse_args()
    started = time.perf_counter()
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    daily = None
    try:
        if not DeltaTable.isDeltaTable(spark, DAILY_PATH):
            raise RuntimeError("Chưa có Gold theo ngày. Hãy chạy gold_air_quality_daily.py trước.")
        target = DeltaTable.forPath(spark, DAILY_PATH)
        current = target.toDF()

        version = DeltaTable.forPath(spark, GOLD_PATH).history(1).select("version").first()["version"]
        print("Phiên bản Gold theo giờ đang đọc:", version)
        hourly = spark.read.format("delta").option("versionAsOf", version).load(GOLD_PATH).select(*COLUMNS)
        # Tính lại từ tất cả giờ của ngày được chọn, kể cả giờ không đổi.
        daily = build_daily(select_hours(hourly, current, args.from_date_vn)).persist(StorageLevel.DISK_ONLY)
        if daily.isEmpty():
            print("Không có dữ liệu theo giờ trong cửa sổ cập nhật.")
            return
        print("Kiểm tra các dòng địa điểm-ngày trong cửa sổ cập nhật:")
        check_daily(daily)

        batch = daily.drop("_distinct_hours", "_first_hour", "_last_hour")
        if {c.name: c.dataType for c in batch.schema} != {c.name: c.dataType for c in current.schema}:
            raise RuntimeError("Schema Gold theo ngày không khớp. Kiểm tra bản full refresh.")
        merge_daily(target, batch)

        print("ĐÃ HOÀN THÀNH GOLD THEO NGÀY INCREMENTAL")
        print("Đường dẫn:", DAILY_PATH)
        print(f"Tổng thời gian: {time.perf_counter() - started:.1f} giây")
    finally:
        if daily is not None:
            daily.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
