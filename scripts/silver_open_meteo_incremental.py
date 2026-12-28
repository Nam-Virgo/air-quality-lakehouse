# ============================================================
# Open-Meteo Silver - Incremental
# Chạy sau Bronze incremental; dùng chung transform với initial.
# ============================================================

import time
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark import StorageLevel

from silver_open_meteo_initial import (
    BRONZE_PATH, SILVER_PATH, OUTPUT_FILES,
    create_spark, transform_bronze, validate_silver,
)

OVERLAP_DAYS = 7


def select_incremental(bronze_df, watermark_df):
    transformed = transform_bronze(bronze_df)
    return (
        transformed.join(F.broadcast(watermark_df), "location_key", "left")
        .filter(
            F.col("timestamp_utc").isNull()
            | F.col("_max_time").isNull()
            | (
                F.col("timestamp_utc") >= F.date_trunc(
                    "DAY", F.col("_max_time") - F.expr(f"INTERVAL {OVERLAP_DAYS} DAYS")
                )
            )
        )
        .drop("_max_time")
    )


def merge_to_silver(spark, df):
    # Giữ metadata ingest đồng bộ với Bronze, nhưng không ghi lại dòng không đổi.
    value_columns = [c for c in df.columns if c not in ["location_key", "timestamp_utc"]]
    changed_condition = "NOT (" + " AND ".join(
        f"target.`{column}` <=> source.`{column}`" for column in value_columns
    ) + ")"

    (
        DeltaTable.forPath(spark, SILVER_PATH).alias("target")
        .merge(
            df.coalesce(OUTPUT_FILES).alias("source"),
            "target.location_key = source.location_key "
            "AND target.timestamp_utc = source.timestamp_utc",
        )
        .whenMatchedUpdateAll(condition=changed_condition)
        .whenNotMatchedInsertAll()
        .execute()
    )


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    batch_df = None
    started = time.perf_counter()
    try:
        if not DeltaTable.isDeltaTable(spark, SILVER_PATH):
            raise RuntimeError("Chưa có Silver. Chạy silver_open_meteo_initial.py trước.")

        target = spark.read.format("delta").load(SILVER_PATH)
        if not {"timestamp_utc", "date_vn", "hour_vn"}.issubset(target.columns):
            raise RuntimeError("Silver chưa có schema mới. Chạy lại initial trước.")

        # Một truy vấn watermark cho tất cả địa điểm.
        watermarks = target.groupBy("location_key").agg(
            F.max("timestamp_utc").alias("_max_time")
        )
        bronze = spark.read.format("delta").load(BRONZE_PATH)
        batch_df = select_incremental(bronze, watermarks).persist(StorageLevel.MEMORY_AND_DISK)

        if not batch_df.take(1):
            print("Không có dữ liệu trong cửa sổ incremental.")
            return

        # Bao gồm toàn bộ dữ liệu của địa điểm mới chưa có trong Silver.
        summary = validate_silver(batch_df)
        merge_started = time.perf_counter()
        merge_to_silver(spark, batch_df)

        print("\nSILVER OPEN-METEO INCREMENTAL COMPLETED")
        print("Rows processed (không phải số dòng insert):", summary["rows"])
        print("Weather flagged rows:", summary["weather_flagged_rows"])
        print(f"MERGE seconds: {time.perf_counter() - merge_started:.1f}")
        print(f"Total seconds: {time.perf_counter() - started:.1f}")
    finally:
        if batch_df is not None:
            batch_df.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
