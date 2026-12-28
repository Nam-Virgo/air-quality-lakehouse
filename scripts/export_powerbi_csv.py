"""Xuất bảng Gold thành CSV để Power BI đọc từ thư mục data/."""

import argparse
import csv
from datetime import date
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

GOLD = "s3a://air-quality/gold"
OUTPUT_DIR = Path("/home/jovyan/work/data")
VN_TZ = "Asia/Ho_Chi_Minh"
MODELS = {
    "hybrid": "pm25_forecast_hourly",
    "forecast_weather": "pm25_forecast_open_meteo_hourly",
    "historical_weather": "pm25_forecast_open_meteo_history_train_hourly",
}


def read_gold(spark, table):
    return spark.read.format("delta").load(f"{GOLD}/{table}")


def write_csv(df, path):
    """Ghi file tạm trước; chỉ thay file cũ khi xuất thành công."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = None
    count = 0
    try:
        with NamedTemporaryFile(
            mode="w", newline="", encoding="utf-8-sig",
            dir=path.parent, prefix=f".{path.name}.", suffix=".tmp", delete=False,
        ) as temp:
            temp_path = Path(temp.name)
            writer = csv.writer(temp)
            writer.writerow(df.columns)
            for row in df.toLocalIterator():
                writer.writerow(row)
                count += 1
        if count == 0:
            raise RuntimeError(f"{path.name} không có dòng dữ liệu; giữ nguyên file cũ.")
        os.replace(temp_path, path)
        print(f"Đã xuất {path.name}: {count:,} dòng → {path}", flush=True)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)


def export_history(spark, output_dir, hourly_days):
    from pyspark.sql import functions as F

    daily = read_gold(spark, "air_quality_daily").select(
        "location_key", "date_vn", "pm25_avg", "hours_with_pm25"
    )
    hourly = read_gold(spark, "air_quality_hourly")
    latest_day = hourly.agg(F.max("date_vn")).first()[0]
    if latest_day is None:
        raise RuntimeError("Gold theo giờ chưa có dữ liệu.")
    hourly = (
        hourly.where(F.col("date_vn") >= F.date_sub(F.lit(latest_day), hourly_days - 1))
        .select(
            "location_key", "location_name", "date_vn", "hour_vn",
            F.date_format(
                F.from_utc_timestamp("timestamp_utc", VN_TZ), "yyyy-MM-dd HH:mm:ss"
            ).alias("datetime_vn"),
            "pm2_5", "temperature_2m", "relative_humidity_2m", "wind_speed_10m",
            "is_missing_record",
        )
    )
    write_csv(daily, output_dir / "air_quality_daily.csv")
    write_csv(hourly, output_dir / "air_quality_hourly.csv")


def export_forecasts(spark, output_dir, required_issue_date=None):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    missing = [table for table in MODELS.values() if not DeltaTable.isDeltaTable(spark, f"{GOLD}/{table}")]
    if missing:
        raise RuntimeError("Chưa có bảng dự báo Delta: " + ", ".join(missing))

    forecasts = None
    for model_name, table in MODELS.items():
        issued_vn = F.from_utc_timestamp("forecast_issued_at_utc", VN_TZ)
        target_vn = F.from_utc_timestamp("target_timestamp_utc", VN_TZ)
        model_data = read_gold(spark, table).select(
            F.lit(model_name).alias("model_name"),
            "location_key",
            F.to_date(issued_vn).alias("issue_date_vn"),
            F.date_format(issued_vn, "yyyy-MM-dd HH:mm:ss").alias("issue_datetime_vn"),
            "target_date_vn", "target_hour_vn",
            F.date_format(target_vn, "yyyy-MM-dd HH:mm:ss").alias("target_datetime_vn"),
            "horizon_hours", "pm25_forecast", "used_method",
        )
        check = model_data
        if required_issue_date is not None:
            check = check.where(F.col("issue_date_vn") == F.lit(required_issue_date))
        if not check.take(1):
            day = f" cho ngày {required_issue_date}" if required_issue_date else ""
            raise RuntimeError(f"Chưa có kết quả dự báo {model_name}{day}; giữ CSV cũ.")
        forecasts = model_data if forecasts is None else forecasts.unionByName(model_data)

    write_csv(forecasts, output_dir / "pm25_forecasts.csv")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("history", "forecasts"))
    parser.add_argument("--output-dir", type=Path, default=OUTPUT_DIR)
    parser.add_argument("--hourly-days", type=int, default=30, help="Số ngày của CSV theo giờ.")
    parser.add_argument(
        "--require-issue-date", type=date.fromisoformat,
        help="Kiểm tra cả ba bản đã chạy ngày này; vẫn xuất toàn bộ lượt đã lưu.",
    )
    args = parser.parse_args()
    if args.hourly_days < 1:
        parser.error("--hourly-days phải lớn hơn 0.")
    if args.mode != "forecasts" and args.require_issue_date is not None:
        parser.error("--require-issue-date chỉ dùng với forecasts.")

    from gold_air_quality_hourly_initial import create_spark

    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.mode == "history":
            export_history(spark, args.output_dir, args.hourly_days)
        else:
            export_forecasts(spark, args.output_dir, args.require_issue_date)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
