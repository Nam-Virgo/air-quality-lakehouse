# ============================================================
# OpenAQ Silver - Incremental
# Overlap theo từng sensor, dùng chung transform với initial.
# ============================================================

import time
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark import StorageLevel
from silver_openaq_initial import (
    SILVER_PATH, SILVER_COLUMNS, OUTPUT_FILES, create_spark, read_bronze, transform_bronze, validate_silver, select_silver_columns,
)

OVERLAP_DAYS = 7


def select_incremental(bronze, watermarks):
    return (
        transform_bronze(bronze).join(F.broadcast(watermarks), "sensor_id", "left")
        .filter(
            F.col("timestamp_from_utc").isNull()
            | F.col("_max_time").isNull()
            | (F.col("timestamp_from_utc") >= F.col("_max_time") - F.expr(f"INTERVAL {OVERLAP_DAYS} DAYS"))
        ).drop("_max_time")
    )


def merge_to_silver(spark, df):
    value_columns = [c for c in df.columns if c not in ["sensor_id", "timestamp_from_utc"]]
    changed = "NOT (" + " AND ".join(
        f"target.`{name}` <=> source.`{name}`" for name in value_columns
    ) + ")"
    (
        DeltaTable.forPath(spark, SILVER_PATH).alias("target")
        .merge(
            df.coalesce(OUTPUT_FILES).alias("source"),
            "target.sensor_id = source.sensor_id AND target.timestamp_from_utc = source.timestamp_from_utc",
        )
        .whenMatchedUpdateAll(condition=changed)
        .whenNotMatchedInsertAll().execute()
    )


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    batch = None
    started = time.perf_counter()
    try:
        if not DeltaTable.isDeltaTable(spark, SILVER_PATH):
            raise RuntimeError("Chưa có Silver OpenAQ. Chạy initial trước.")
        target = spark.read.format("delta").load(SILVER_PATH)
        if set(target.columns) != set(SILVER_COLUMNS):
            raise RuntimeError("Schema Silver chưa đúng; chạy lại initial.")
        wm = target.groupBy("sensor_id").agg(F.max("timestamp_from_utc").alias("_max_time"))
        # Một lần lấy watermark; sensor mới được xử lý toàn bộ lịch sử.
        watermarks = spark.createDataFrame(wm.collect(), wm.schema)
        batch = select_incremental(read_bronze(spark), watermarks).persist(StorageLevel.MEMORY_AND_DISK)
        if not batch.take(1):
            print("Không có dữ liệu trong cửa sổ incremental.")
            return
        validate_silver(batch)
        merge_started = time.perf_counter()
        merge_to_silver(spark, select_silver_columns(batch))
        print("\nĐÃ HOÀN THÀNH SILVER OPENAQ INCREMENTAL")
        print("Số lần MERGE: 1")
        print(f"Thời gian MERGE: {time.perf_counter() - merge_started:.1f} giây")
        print(f"Tổng thời gian: {time.perf_counter() - started:.1f} giây")
        # Backfill cũ hơn overlap hoặc đổi logic transform: chạy lại initial Silver.
    finally:
        if batch is not None:
            batch.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
