# ============================================================
# OpenWeather Silver - Incremental
# Dùng chung transform, kiểm tra và tạo trục giờ với initial.
# ============================================================

import time
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark import StorageLevel

from silver_openweather_initial import (
    SILVER_PATH, OUTPUT_FILES, create_spark, read_bronze,
    transform_bronze, validate_keys, get_bounds, build_silver, print_summary,
)

OVERLAP_DAYS = 7


def select_bounds(bronze_bounds, watermarks):
    return (
        bronze_bounds.join(F.broadcast(watermarks), "location_key", "left")
        .withColumn(
            "_start_utc",
            F.when(F.col("_max_time").isNull(), F.col("_start_utc")).otherwise(
                F.greatest(
                    F.col("_start_utc"),
                    F.date_trunc("DAY", F.col("_max_time") - F.expr(f"INTERVAL {OVERLAP_DAYS} DAYS")),
                )
            ),
        )
        .drop("_max_time")
    )


def merge_to_silver(spark, df):
    value_columns = [c for c in df.columns if c not in ["location_key", "timestamp_utc"]]
    changed = "NOT (" + " AND ".join(
        f"target.`{name}` <=> source.`{name}`" for name in value_columns
    ) + ")"
    (
        DeltaTable.forPath(spark, SILVER_PATH).alias("target")
        .merge(
            df.coalesce(OUTPUT_FILES).alias("source"),
            "target.location_key = source.location_key "
            "AND target.timestamp_utc = source.timestamp_utc",
        )
        .whenMatchedUpdateAll(condition=changed)
        .whenNotMatchedInsertAll()
        .execute()
    )


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    prepared, batch = None, None
    started = time.perf_counter()
    try:
        if not DeltaTable.isDeltaTable(spark, SILVER_PATH):
            raise RuntimeError("Chưa có Silver OpenWeather. Chạy initial trước.")
        target = spark.read.format("delta").load(SILVER_PATH)
        required = {"timestamp_utc", "date_vn", "hour_vn", "is_missing_record", "pollution_quality_ok", "missing_value_count", "invalid_value_count", "aqi_quality_ok"}
        if not required.issubset(target.columns):
            raise RuntimeError("Schema Silver chưa đúng; chạy lại initial.")

        # Chỉ lấy 69 watermark về driver, không đọc từng địa điểm một.
        watermark_df = target.groupBy("location_key").agg(F.max("timestamp_utc").alias("_max_time"))
        watermark_rows = watermark_df.collect()
        watermarks = spark.createDataFrame(watermark_rows, watermark_df.schema)

        # Đọc một snapshot Bronze, giữ metadata và min-max cho cả địa điểm mới.
        prepared = transform_bronze(read_bronze(spark)).persist(StorageLevel.MEMORY_AND_DISK)
        validate_keys(prepared)
        bounds = select_bounds(get_bounds(prepared), watermarks)
        batch = build_silver(prepared, bounds).persist(StorageLevel.MEMORY_AND_DISK)
        if not batch.take(1):
            print("Không có giờ nào cần xử lý.")
            return

        print_summary(batch)
        merge_started = time.perf_counter()
        merge_to_silver(spark, batch)
        print("\nĐÃ HOÀN THÀNH SILVER OPENWEATHER INCREMENTAL")
        print("Số lần MERGE: 1")
        print(f"Thời gian MERGE: {time.perf_counter() - merge_started:.1f} giây")
        print(f"Tổng thời gian: {time.perf_counter() - started:.1f} giây")
        # Backfill trước cửa sổ overlap: chạy lại initial Silver để đồng bộ lịch sử.
    finally:
        if batch is not None:
            batch.unpersist()
        if prepared is not None:
            prepared.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
