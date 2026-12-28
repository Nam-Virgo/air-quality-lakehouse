"""Đánh giá dự báo PM2.5 đã lưu bằng dữ liệu OpenWeather và OpenAQ tại giờ đích."""

import argparse
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from forecast_pm25 import FORECAST_PATH, VN_TZ
from gold_air_quality_hourly_initial import GOLD_PATH, create_spark


OPENAQ_PATH = "s3a://air-quality/silver/openaq_air_quality"
FORECAST_PATHS = {
    "hybrid": FORECAST_PATH,
    "open-meteo": "s3a://air-quality/gold/pm25_forecast_open_meteo_hourly",
    "open-meteo-history": "s3a://air-quality/gold/pm25_forecast_open_meteo_history_train_hourly",
}
CSV_SUFFIX = {
    "hybrid": "",
    "open-meteo": "_open_meteo",
    "open-meteo-history": "_open_meteo_history",
}
PAIR_KEYS = ["location_key", "target_timestamp_utc"]


def read_snapshot(spark, path):
    version = DeltaTable.forPath(spark, path).history(1).select("version").first()[0]
    df = spark.read.format("delta").option("versionAsOf", version).load(path)
    return df, version


def check_unique(df, keys, label):
    if df.groupBy(*keys).count().where(F.col("count") > 1).take(1):
        raise ValueError(f"{label} bị trùng khóa {keys}; dừng để tránh đếm sai.")


def valid_pm25(column):
    value = F.col(column)
    return value.isNotNull() & ~F.isnan(value) & (value >= 0) & (value < float("inf"))


def match_actuals(forecasts, actuals, as_of, period_hours=0):
    df = forecasts.join(actuals, PAIR_KEYS, "left")
    actual = F.col("pm25_actual")
    due = F.col("target_timestamp_utc").cast("long") + period_hours * 3600 <= F.lit(as_of.timestamp())
    valid = valid_pm25("pm25_actual")
    return (
        df.withColumn(
            "status",
            F.when(~due, F.lit("not_due"))
             .when(valid, F.lit("scored"))
             .otherwise(F.lit("missing_actual")),
        )
        .withColumn(
            "signed_error",
            F.when(F.col("status") == "scored", F.col("pm25_forecast") - actual),
        )
        .withColumn("absolute_error", F.abs("signed_error"))
    )


def metrics(df, *groups):
    return df.groupBy(*groups).agg(
        F.count("*").alias("n_forecasts"),
        F.count("signed_error").alias("n_scored"),
        F.count(F.when(F.col("status") == "missing_actual", 1)).alias("n_missing_actual"),
        F.count(F.when(F.col("status") == "not_due", 1)).alias("n_not_due"),
        F.round(F.avg("absolute_error"), 3).alias("mae"),
        F.round(F.sqrt(F.avg(F.pow(F.col("signed_error"), 2))), 3).alias("rmse"),
        F.round(F.avg("signed_error"), 3).alias("bias"),
    )


def show_scores(details, label, stem, export_dir, extra_columns=()):
    overall = metrics(details)
    by_horizon = metrics(details, "horizon_hours").orderBy("horizon_hours")
    print(f"{label} — tổng hợp (MAE, RMSE và bias theo µg/m³):")
    overall.show(truncate=False)
    print(f"{label} — theo số giờ dự báo trước:")
    by_horizon.show(24, truncate=False)

    if export_dir is not None:
        export_dir.mkdir(parents=True, exist_ok=True)
        details.select(
            "location_key", "forecast_issued_at_utc", "forecast_generated_at_utc",
            "target_timestamp_utc", "target_date_vn", "target_hour_vn", "horizon_hours",
            "used_method", "pm25_forecast", "pm25_actual", "signed_error",
            "absolute_error", "status", *extra_columns,
        ).orderBy("location_key", "horizon_hours").toPandas().to_csv(
            export_dir / f"{stem}_details.csv", index=False, encoding="utf-8-sig"
        )
        by_horizon.toPandas().to_csv(
            export_dir / f"{stem}_by_horizon.csv", index=False, encoding="utf-8-sig"
        )
        print(f"Đã xuất CSV: {export_dir / stem}_*.csv")


def evaluate_openaq(spark, forecasts, openweather_actuals, issue, as_of, stem, export_dir):
    if not DeltaTable.isDeltaTable(spark, OPENAQ_PATH):
        print("Chưa có bảng Silver OpenAQ; đã giữ kết quả chấm OpenWeather ở trên.")
        return

    station_forecasts = forecasts.where(F.col("location_key").rlike(r"^openaq_[0-9]+$"))
    if not station_forecasts.take(1):
        print("Lượt này không có dự báo cho địa điểm OpenAQ.")
        return

    openaq, version = read_snapshot(spark, OPENAQ_PATH)
    actuals = (
        openaq.where(
            F.col("measurement_quality_ok") & (F.col("parameter") == "pm2_5")
            & (F.col("unit") == "µg/m³") & valid_pm25("value")
            & F.col("timestamp_from_utc").between(
                F.lit(issue + timedelta(hours=1)), F.lit(issue + timedelta(hours=24))
            )
        )
        .select(
            "location_key", "sensor_id",
            F.col("timestamp_from_utc").alias("target_timestamp_utc"),
            F.col("value").alias("pm25_actual"),
        )
        .join(station_forecasts.select("location_key").distinct(), "location_key", "left_semi")
    )
    check_unique(actuals, PAIR_KEYS, "Số đo PM2.5 OpenAQ theo trạm và giờ")
    print(f"Phiên bản Silver OpenAQ: {version}")
    # Mỗi số đo là khoảng [giờ đích, giờ đích + 1h); chờ hết khoảng mới chấm.
    details = match_actuals(station_forecasts, actuals, as_of, period_hours=1).join(
        openweather_actuals.withColumnRenamed("pm25_actual", "pm25_openweather"), PAIR_KEYS, "left"
    ).cache()
    try:
        show_scores(details, "OpenAQ", stem + "_openaq", export_dir,
                    extra_columns=("sensor_id", "pm25_openweather"))
        print("So sánh trên cùng cặp trạm–giờ có đủ OpenAQ và OpenWeather:")
        details.where((F.col("status") == "scored") & valid_pm25("pm25_openweather")).agg(
            F.count("*").alias("n_pairs"),
            F.round(F.avg("absolute_error"), 3).alias("mae_forecast_vs_openaq"),
            F.round(F.avg(F.abs(F.col("pm25_openweather") - F.col("pm25_actual"))), 3)
             .alias("mae_openweather_vs_openaq"),
        ).show(truncate=False)
    finally:
        details.unpersist()


def evaluate(spark, issue_date, issue_hour, export_dir, variant="hybrid"):
    forecast_path = FORECAST_PATHS[variant]
    print(f"Đang chấm bản {variant}: {forecast_path}")
    issue_vn = datetime.combine(issue_date, time(hour=issue_hour), VN_TZ)
    issue = issue_vn.astimezone(timezone.utc)
    if not DeltaTable.isDeltaTable(spark, forecast_path):
        print("Chưa có bảng dự báo thật. Lệnh --dry-run không ghi bảng.")
        return

    forecasts, forecast_version = read_snapshot(spark, forecast_path)
    forecasts = forecasts.where(F.col("forecast_issued_at_utc") == F.lit(issue))
    if not forecasts.take(1):
        print(f"Không tìm thấy lượt dự báo đã lưu lúc {issue_vn:%Y-%m-%d %H:%M} giờ Việt Nam.")
        return
    check_unique(
        forecasts, ["location_key", "forecast_issued_at_utc", "horizon_hours"], "Bảng dự báo"
    )

    hourly, version = read_snapshot(spark, GOLD_PATH)
    actuals = (
        hourly.where(F.col("timestamp_utc").between(
            F.lit(issue + timedelta(hours=1)), F.lit(issue + timedelta(hours=24))
        ))
        .select("location_key", F.col("timestamp_utc").alias("target_timestamp_utc"),
                F.col("pm2_5").alias("pm25_actual"))
    )
    check_unique(actuals, ["location_key", "target_timestamp_utc"], "Gold hourly")

    as_of = datetime.now(timezone.utc)
    stem = f"pm25_evaluation_{issue_vn:%Y-%m-%d_%H%M}{CSV_SUFFIX[variant]}"
    print(f"Lượt phát: {issue_vn:%Y-%m-%d %H:%M} giờ Việt Nam")
    print(f"Phiên bản dự báo: {forecast_version} | Gold hourly: {version}")

    details = match_actuals(forecasts, actuals, as_of).cache()
    try:
        show_scores(details, "OpenWeather", stem, export_dir)
    finally:
        details.unpersist()
    evaluate_openaq(spark, forecasts, actuals, issue, as_of, stem, export_dir)


def main():
    parser = argparse.ArgumentParser(description="Chấm sai số PM2.5 của một lượt phát.")
    parser.add_argument("--issue-date", required=True, type=date.fromisoformat, help="Ngày phát ở Việt Nam.")
    parser.add_argument("--issue-hour-vn", type=int, default=10, choices=range(24), help="Mặc định: 10.")
    parser.add_argument("--export-dir", type=Path, help="Thư mục lưu CSV, nếu cần.")
    parser.add_argument(
        "--variant", choices=(*FORECAST_PATHS, "both", "all"), default="hybrid",
        help="both: Hybrid và Open-Meteo bản cũ; all: chấm cả ba bản. Mặc định: hybrid.",
    )
    args = parser.parse_args()

    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.variant == "all":
            variants = tuple(FORECAST_PATHS)
        elif args.variant == "both":
            variants = ("hybrid", "open-meteo")
        else:
            variants = (args.variant,)
        for variant in variants:
            evaluate(spark, args.issue_date, args.issue_hour_vn, args.export_dir, variant)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
