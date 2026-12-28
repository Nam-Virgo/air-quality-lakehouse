# Cập nhật Gold theo giờ sau khi chạy incremental của hai bảng Silver.
import argparse
import time
from datetime import date

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import functions as F

from gold_air_quality_hourly_initial import (
    GOLD_PATH,
    KEY,
    POLLUTION_COLUMNS,
    POLLUTION_PATH,
    WEATHER_COLUMNS,
    WEATHER_PATH,
    build_gold,
    check_keys,
    create_spark,
    read_silver,
)

# Đọc lại 7 ngày trước ngày UTC cuối của từng địa điểm trong Gold.
OVERLAP_DAYS = 7


def filter_window(df, bounds, from_date):
    df = df.join(bounds, "location_key", "left")
    # Địa điểm mới chưa có mốc Gold: lấy toàn bộ lịch sử của địa điểm đó.
    start = F.col("_start_utc")
    if from_date is not None:
        start = F.when(
            start.isNotNull(),
            F.least(start, F.to_timestamp(F.lit(from_date.isoformat()))),
        )
    return df.filter(start.isNull() | (F.col("timestamp_utc") >= start)).drop("_start_utc")


def merge_gold(target, batch):
    columns = [name for name in batch.columns if name not in KEY]
    changed = " OR ".join(f"NOT (g.`{name}` <=> s.`{name}`)" for name in columns)
    return (
        target.alias("g")
        .merge(
            batch.alias("s"),
            "g.location_key = s.location_key AND g.timestamp_utc = s.timestamp_utc",
        )
        .whenMatchedUpdateAll(condition=changed)
        .whenNotMatchedInsertAll()
        .execute()
    )


def main():
    parser = argparse.ArgumentParser(description="Cập nhật bảng Gold theo giờ.")
    parser.add_argument(
        "--from-date-utc",
        type=date.fromisoformat,
        help="Mở rộng cửa sổ từ ngày UTC YYYY-MM-DD khi Silver có backfill cũ.",
    )
    args = parser.parse_args()
    started = time.perf_counter()
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    batch = None
    try:
        if not DeltaTable.isDeltaTable(spark, GOLD_PATH):
            raise RuntimeError("Chưa có Gold theo giờ. Hãy chạy script initial trước.")
        target = DeltaTable.forPath(spark, GOLD_PATH)
        current = target.toDF()
        bounds = current.groupBy("location_key").agg(
            F.date_trunc(
                "day", F.max("timestamp_utc") - F.expr(f"INTERVAL {OVERLAP_DAYS} DAYS")
            ).alias("_start_utc")
        )

        pollution = filter_window(
            read_silver(spark, POLLUTION_PATH, POLLUTION_COLUMNS), bounds, args.from_date_utc
        )
        weather = filter_window(
            read_silver(spark, WEATHER_PATH, [*KEY, *WEATHER_COLUMNS, "weather_quality_ok"]),
            bounds,
            args.from_date_utc,
        )
        check_keys(pollution, "Silver OpenWeather trong cửa sổ cập nhật")
        check_keys(weather, "Silver Open-Meteo trong cửa sổ cập nhật")

        batch = build_gold(pollution, weather).persist(StorageLevel.DISK_ONLY)
        actual = {field.name: field.dataType for field in batch.schema}
        expected = {field.name: field.dataType for field in current.schema}
        if actual != expected:
            raise RuntimeError("Schema Gold không khớp với dữ liệu ghép. Kiểm tra script initial.")

        # Một lô mới có thể chưa ghép được khí tượng; vẫn giữ giờ OpenWeather.
        stats = batch.agg(
            F.count("*").alias("rows"),
            F.countDistinct("location_key").alias("locations"),
            F.min("timestamp_utc").alias("first"),
            F.max("timestamp_utc").alias("last"),
            F.count(F.when(~F.col("has_weather_record"), 1)).alias("no_weather"),
            F.count(F.when(F.col("pm2_5").isNull(), 1)).alias("no_pm25"),
        ).first()
        if not stats["rows"]:
            print("Không có dòng OpenWeather trong cửa sổ cập nhật.")
            return

        print("Số dòng đem so sánh:", stats["rows"])
        print("Số địa điểm:", stats["locations"])
        print("Khoảng thời gian UTC:", stats["first"], "đến", stats["last"])
        print("Số giờ chưa ghép được khí tượng:", stats["no_weather"])
        print("Số giờ thiếu PM2.5:", stats["no_pm25"])

        merge_gold(target, batch)
        print("ĐÃ HOÀN THÀNH GOLD THEO GIỜ INCREMENTAL")
        print("Đường dẫn:", GOLD_PATH)
        print(f"Tổng thời gian: {time.perf_counter() - started:.1f} giây")
    finally:
        if batch is not None:
            batch.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
