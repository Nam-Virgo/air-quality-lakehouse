"""Dự báo PM2.5 theo giờ từ mô hình hybrid đã huấn luyện."""

import argparse
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
import json
import math
from pathlib import Path
from zoneinfo import ZoneInfo

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
FORECAST_PATH = "s3a://air-quality/gold/pm25_forecast_hourly"
DEFAULT_MODEL_DIR = "/home/jovyan/work/models/pm25_xgboost_hybrid"
FEATURES = [
    "pm25_latest", "pm25_avg_24h", "pm25_hours_24h", "horizon_hours",
    "target_hour_vn", "target_day_of_week_vn", "target_month_vn",
]
METHODS = {"latest", "same_hour", "xgboost"}
OUTPUT_SCHEMA = """
    location_key STRING, forecast_issued_at_utc TIMESTAMP,
    forecast_generated_at_utc TIMESTAMP, target_timestamp_utc TIMESTAMP,
    target_date_vn DATE, target_hour_vn INT, horizon_hours INT,
    input_cutoff_utc TIMESTAMP, availability_lag_hours INT,
    pm25_forecast DOUBLE, selected_method STRING, used_method STRING,
    pm25_xgboost DOUBLE, pm25_latest DOUBLE, pm25_same_hour DOUBLE,
    pm25_latest_timestamp_utc TIMESTAMP, pm25_same_hour_timestamp_utc TIMESTAMP,
    pm25_hours_24h INT, gold_hourly_version LONG, model_id STRING
"""


def build_features(locations, hourly, issue_utc, lag):
    """hourly ánh xạ (location_key, timestamp_utc) sang PM2.5."""
    cutoff = issue_utc - timedelta(hours=lag)
    history_hours = [cutoff - timedelta(hours=h) for h in range(24)]
    rows = []
    for location in locations:
        valid = [(ts, hourly.get((location, ts))) for ts in history_hours]
        valid = [(ts, val) for ts, val in valid if val is not None and math.isfinite(val)]
        latest_ts, latest = valid[0] if valid else (None, None)
        avg = sum(val for _, val in valid) / len(valid) if valid else None
        for horizon in range(1, 25):
            target = issue_utc + timedelta(hours=horizon)
            target_vn = target.astimezone(VN_TZ)
            # Cùng quy tắc với gold_pm25_training.py, không dùng giờ sau cutoff.
            offset = 24 * ((horizon + lag + 23) // 24)
            same_hour_ts = target - timedelta(hours=offset)
            same_hour = hourly.get((location, same_hour_ts))
            if same_hour is not None and not math.isfinite(same_hour):
                same_hour = None
            rows.append({
                "location_key": location,
                "forecast_issued_at_utc": issue_utc,
                "target_timestamp_utc": target,
                "target_date_vn": target_vn.date(),
                "target_hour_vn": target_vn.hour,
                "target_day_of_week_vn": (target_vn.weekday() + 1) % 7 + 1,
                "target_month_vn": target_vn.month,
                "horizon_hours": horizon,
                "input_cutoff_utc": cutoff,
                "availability_lag_hours": lag,
                "pm25_latest": latest,
                "pm25_avg_24h": avg,
                "pm25_hours_24h": len(valid),
                "pm25_latest_timestamp_utc": latest_ts,
                "pm25_same_hour_timestamp_utc": same_hour_ts,
                "pm25_same_hour": same_hour,
            })
    return rows


def select_prediction(method, row, xgb_value):
    if method == "same_hour" and row["pm25_same_hour"] is not None:
        return "same_hour", row["pm25_same_hour"]
    if method in {"same_hour", "latest"} and row["pm25_latest"] is not None:
        return "latest", row["pm25_latest"]
    return "xgboost", xgb_value


def read_hourly(spark, issue, lag):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    from gold_air_quality_hourly_initial import GOLD_PATH

    version = DeltaTable.forPath(spark, GOLD_PATH).history(1).select("version").first()[0]
    cutoff = issue - timedelta(hours=lag)
    source = (
        spark.read.format("delta").option("versionAsOf", version).load(GOLD_PATH)
        .select("location_key", "timestamp_utc", "pm2_5")
        .where(F.col("timestamp_utc") <= F.lit(cutoff))
    )
    locations = sorted(r.location_key for r in source.select("location_key").distinct().collect()
                       if r.location_key)
    if not locations:
        raise RuntimeError("Gold hourly không có địa điểm nào trước cutoff.")
    # Hai quy tắc lịch sử chỉ cần các giờ từ cutoff - 23h đến cutoff.
    history = (
        source.where(F.col("timestamp_utc") >= F.lit(cutoff - timedelta(hours=23)))
        .select("location_key", F.col("timestamp_utc").cast("long").alias("hour_epoch"), "pm2_5")
        .collect()
    )
    hourly = {}
    for row in history:
        ts = datetime.fromtimestamp(row.hour_epoch, timezone.utc)
        key = (row.location_key, ts)
        if key in hourly:
            raise RuntimeError(f"Trùng khóa Gold hourly: {key}")
        hourly[key] = row.pm2_5
    return locations, hourly, int(version)


def save_forecast(spark, dataframe):
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, FORECAST_PATH):
        dataframe.write.format("delta").mode("errorifexists").save(FORECAST_PATH)
        return
    (DeltaTable.forPath(spark, FORECAST_PATH).alias("t")
     .merge(dataframe.alias("s"), """
         t.location_key = s.location_key
         AND t.forecast_issued_at_utc = s.forecast_issued_at_utc
         AND t.horizon_hours = s.horizon_hours
     """)
     .whenNotMatchedInsertAll().execute())


def forecast_pm25(spark, model_dir, issue_date=None, dry_run=False):
    import numpy as np
    import pandas as pd
    import xgboost as xgb

    meta_bytes = (model_dir / "metadata.json").read_bytes()
    meta = json.loads(meta_bytes)
    model_bytes = (model_dir / "pm25_xgboost.json").read_bytes()
    model_id = sha256(model_bytes + b"\0" + meta_bytes).hexdigest()
    config = meta["forecast_config"]
    rules = meta["methods_by_horizon"]
    if meta["features"] != FEATURES or set(rules) != {str(h) for h in range(1, 25)}:
        raise ValueError("Metadata không khớp với model hybrid hoặc thiếu quy tắc 24 mốc.")
    if not set(rules.values()) <= METHODS:
        raise ValueError("Metadata có phương pháp dự báo không được hỗ trợ.")
    lag = int(config["availability_lag_hours"])
    if lag < 0:
        raise ValueError("Độ trễ dữ liệu không hợp lệ.")
    vn_day = issue_date or datetime.now(VN_TZ).date()
    issue = datetime.combine(vn_day, time(hour=int(config["issue_hour_vn"])), VN_TZ)
    issue = issue.astimezone(timezone.utc)
    first_target = issue + timedelta(hours=1)

    def check_live_window():
        if not dry_run and not issue <= datetime.now(timezone.utc) < first_target:
            raise ValueError("Chỉ ghi dự báo live từ giờ phát đến trước giờ đích đầu tiên. Dùng --dry-run để thử ngoài khung giờ.")

    check_live_window()
    locations, hourly, version = read_hourly(spark, issue, lag)
    rows = build_features(locations, hourly, issue, lag)
    if not any(r["pm25_hours_24h"] > 0 for r in rows):
        raise RuntimeError("Không có PM2.5 trong cửa sổ đầu vào. Hãy kiểm tra job cập nhật Gold hourly.")
    matrix = xgb.DMatrix(pd.DataFrame(rows)[FEATURES].astype("float32"), missing=np.nan)
    model = xgb.Booster()
    model.load_model(bytearray(model_bytes))
    predictions = model.predict(matrix)
    if not np.isfinite(predictions).all():
        raise RuntimeError("Mô hình trả về giá trị dự báo không hợp lệ.")

    generated = datetime.now(timezone.utc)
    output = []
    for row, value in zip(rows, predictions, strict=True):
        value = float(max(value, 0)) if meta["clip_predictions_at_zero"] else float(value)
        method = rules[str(row["horizon_hours"])]
        used, prediction = select_prediction(method, row, value)
        output.append({
            **{k: v for k, v in row.items()
               if k not in {"pm25_avg_24h", "target_day_of_week_vn", "target_month_vn"}},
            "forecast_generated_at_utc": generated,
            "pm25_forecast": prediction,
            "selected_method": method,
            "used_method": used,
            "pm25_xgboost": value,
            "gold_hourly_version": version,
            "model_id": model_id,
        })

    df = spark.createDataFrame(output, OUTPUT_SCHEMA)
    print("Giờ phát (Việt Nam):", issue.astimezone(VN_TZ))
    print("Cutoff (Việt Nam):", rows[0]["input_cutoff_utc"].astimezone(VN_TZ))
    print(f"Gold hourly v{version} | {len(locations)} địa điểm | {len(output)} dòng dự báo")
    df.groupBy("selected_method", "used_method").count().show()
    if dry_run:
        df.select("location_key", "target_date_vn", "target_hour_vn", "pm25_forecast", "used_method").show(12)
        print("Chạy thử: không ghi Delta.")
    else:
        check_live_window()
        save_forecast(spark, df)
        print("Đã lưu dự báo vào:", FORECAST_PATH)
    return df


def main():
    from gold_air_quality_hourly_initial import create_spark

    parser = argparse.ArgumentParser(description="Dự báo PM2.5 cho 24 mốc tiếp theo.")
    parser.add_argument("--model-dir", type=Path, default=Path(DEFAULT_MODEL_DIR))
    parser.add_argument("--issue-date", type=date.fromisoformat, help="Ngày phát theo giờ Việt Nam.")
    parser.add_argument("--dry-run", action="store_true", help="Tạo và xem dự báo, không ghi Delta.")
    args = parser.parse_args()

    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        forecast_pm25(spark, args.model_dir, args.issue_date, args.dry_run)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
