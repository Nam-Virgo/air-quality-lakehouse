"""Bản PM2.5 có khí tượng: tải forecast theo run, train, rồi phát dự báo 10h."""
import argparse
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
import json
import math
from pathlib import Path

from forecast_pm25 import FEATURES, VN_TZ, build_features, read_hourly

MODEL = "ecmwf_ifs"
API = "https://single-runs-api.open-meteo.com/v1/forecast"
HOUR, LAG = 10, 11
KEYS = ["location_key", "forecast_issued_at_utc", "target_timestamp_utc"]
WEATHER = {
    "temperature_2m": "°C",
    "relative_humidity_2m": "%",
    "wind_speed_10m": "m/s",
    "precipitation": "mm",
}
OUT = "s3a://air-quality/gold/pm25_forecast_open_meteo_hourly"
WORK = Path("/home/jovyan/work")
WX_SCHEMA = (
    "location_key STRING, forecast_issued_at_utc LONG, target_timestamp_utc LONG, "
    "weather_run_epoch LONG, " + ", ".join(f"wx_{v} DOUBLE" for v in WEATHER)
)
WX_FEATURES = [f"wx_{v}" for v in WEATHER]


def issue_and_run(day):
    issue = datetime.combine(day, time(HOUR), VN_TZ).astimezone(timezone.utc)
    # 10h VN = 03 UTC. Cố định run 18 UTC hôm trước, cách giờ phát 9h.
    return issue, issue - timedelta(hours=9)


def locations_from_gold(spark):
    from pyspark.sql import functions as F
    from gold_air_quality_hourly_initial import GOLD_PATH

    locations = (
        spark.read.format("delta").load(GOLD_PATH)
        .select("location_key", "latitude", "longitude").dropna().distinct().collect()
    )
    if not locations or len({r.location_key for r in locations}) != len(locations):
        raise ValueError("Gold thiếu danh sách địa điểm hoặc có tọa độ xung đột.")
    return sorted(locations, key=lambda r: r.location_key)


def parse_weather(body, locations, issue, run):
    if isinstance(body, dict):
        body = [body]
    if not isinstance(body, list) or len(body) != len(locations):
        raise ValueError("Số vị trí Open-Meteo trả về không khớp yêu cầu.")
    result = []
    start, end = issue + timedelta(hours=1), issue + timedelta(hours=24)
    for loc, item in zip(locations, body, strict=True):
        units, hourly = item["hourly_units"], item["hourly"]
        if item.get("utc_offset_seconds") != 0 or any(units.get(v) != unit for v, unit in WEATHER.items()):
            raise ValueError("Đơn vị hoặc múi giờ forecast không khớp cấu hình.")
        timestamps = hourly["time"]
        if any(len(hourly[v]) != len(timestamps) for v in WEATHER):
            raise ValueError("Số giá trị khí tượng không khớp số mốc.")
        seen = set()
        for k, value in enumerate(timestamps):
            dt = datetime.fromisoformat(value).replace(tzinfo=timezone.utc)
            if not start <= dt <= end:
                continue
            if dt in seen:
                raise ValueError("Forecast khí tượng trùng giờ.")
            row = {f"wx_{v}": hourly[v][k] for v in WEATHER}
            if any(x is None or not math.isfinite(x) for x in row.values()):
                raise ValueError(f"Thiếu giá trị khí tượng cho {loc.location_key}, {dt}.")
            seen.add(dt)
            result.append({
                "location_key": loc.location_key,
                "forecast_issued_at_utc": int(issue.timestamp()),
                "target_timestamp_utc": int(dt.timestamp()),
                "weather_run_epoch": int(run.timestamp()),
                **row,
            })
        if seen != {issue + timedelta(hours=h) for h in range(1, 25)}:
            raise ValueError(f"Không có đủ 24 giờ khí tượng cho {loc.location_key}.")
    return result


def fetch_day(session, locations, day, cache):
    issue, run = issue_and_run(day)
    if run >= datetime.now(timezone.utc):
        raise ValueError("Bản forecast khí tượng được chọn chưa tới giờ khởi tạo.")
    cache.mkdir(parents=True, exist_ok=True)
    path = cache / f"{day}.jsonl"
    if path.exists():
        return path
    rows = []
    for i in range(0, len(locations), 10):
        batch = locations[i:i + 10]
        resp = session.get(API, params={
            "latitude": ",".join(str(l.latitude) for l in batch),
            "longitude": ",".join(str(l.longitude) for l in batch),
            "run": run.strftime("%Y-%m-%dT%H:%M"), "models": MODEL,
            "hourly": ",".join(WEATHER), "timezone": "GMT", "wind_speed_unit": "ms",
            "forecast_days": 3,
        }, timeout=60)
        if not resp.ok:
            raise RuntimeError(f"Open-Meteo HTTP {resp.status_code} cho run {run}: {resp.text[:300]}")
        rows.extend(parse_weather(resp.json(), batch, issue, run))
    temp = path.with_suffix(".tmp")
    temp.write_text("".join(json.dumps(row, allow_nan=False) + "\n" for row in rows), encoding="utf-8")
    temp.replace(path)
    print(f"Đã lưu forecast khí tượng ngày {day}: {len(rows)} dòng; run {run}")
    return path


def fit(train, val, features):
    import xgboost as xgb

    def matrix(frame):
        return xgb.DMatrix(frame[features], label=frame["label_pm25"])
    dv = matrix(val)
    model = xgb.train(
        {"objective": "reg:squarederror", "eval_metric": "mae", "tree_method": "hist",
         "max_depth": 6, "learning_rate": 0.06, "nthread": 4, "seed": 42},
        matrix(train), num_boost_round=600, evals=[(dv, "validation")],
        early_stopping_rounds=30, verbose_eval=False,
    )
    return model[:model.best_iteration + 1]


def train_weather(spark, cache, model_dir):
    import numpy as np
    import pandas as pd
    import xgboost as xgb
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    from gold_air_quality_hourly_initial import GOLD_PATH, check_keys
    from gold_pm25_training import build_training

    files = sorted(cache.glob("*.jsonl"))
    if not files:
        raise ValueError("Chưa có khí tượng dự báo. Chạy fetch trước.")
    wx = spark.read.schema(WX_SCHEMA).json([str(p) for p in files])
    if wx.groupBy(*KEYS).count().where("count > 1").take(1):
        raise ValueError("Khí tượng trùng khóa.")
    if wx.where(
        (F.col("forecast_issued_at_utc") - F.col("weather_run_epoch") != 9 * 3600)
        | ((F.col("target_timestamp_utc") - F.col("forecast_issued_at_utc")) < 3600)
        | ((F.col("target_timestamp_utc") - F.col("forecast_issued_at_utc")) > 24 * 3600)
    ).take(1):
        raise ValueError("Run hoặc giờ đích khí tượng không hợp lệ.")
    for key in KEYS[1:]:
        wx = wx.withColumn(key, F.timestamp_seconds(key))

    ver = DeltaTable.forPath(spark, GOLD_PATH).history(1).select("version").first()[0]
    hourly = (spark.read.format("delta").option("versionAsOf", ver).load(GOLD_PATH)
              .select("location_key", "timestamp_utc", "pm2_5"))
    check_keys(hourly, "Gold theo giờ")
    samples = build_training(hourly, HOUR, LAG).join(wx, KEYS, "inner").dropna(
        subset=["label_pm25", *WX_FEATURES]
    )
    issue = F.col(KEYS[1]).cast("long")
    target = F.col(KEYS[2]).cast("long")
    dates = [r[0] for r in samples.select(issue.alias("epoch")).distinct().orderBy("epoch").collect()]
    if len(dates) < 30:
        raise ValueError(f"Chỉ có {len(dates)} ngày ghép được. Cần tối thiểu 30 ngày có nhãn.")
    v, t = dates[len(dates) * 70 // 100], dates[len(dates) * 85 // 100]
    cols = [F.col(c).cast("float").alias(c) for c in [*FEATURES, *WX_FEATURES, "label_pm25"]]
    train, val, test = [
        samples.where(condition).select(*cols).toPandas()
        for condition in [(issue < v) & (target < v), (issue >= v) & (issue < t) & (target < t), issue >= t]
    ]
    if any(frame.empty for frame in (train, val, test)):
        raise ValueError("Một tập train/validation/test bị rỗng.")
    print(f"Số ngày ghép: {len(dates)}. Số mẫu train/validation/test: {len(train)}/{len(val)}/{len(test)}.")
    model = fit(train, val, FEATURES + WX_FEATURES)
    base = fit(train, val, FEATURES)
    y = test["label_pm25"].to_numpy()
    p = np.maximum(model.predict(xgb.DMatrix(test[FEATURES + WX_FEATURES])), 0)
    b = np.maximum(base.predict(xgb.DMatrix(test[FEATURES])), 0)
    horizon = test["horizon_hours"].to_numpy()

    def score(name, mask):
        return {"horizon": name, "n": int(mask.sum()),
                "mae_weather": float(np.abs(y[mask] - p[mask]).mean()),
                "mae_without_weather": float(np.abs(y[mask] - b[mask]).mean())}
    report = [score("all", np.ones(len(test), dtype=bool))]
    report.extend(score(h, horizon == h) for h in range(1, 25) if (horizon == h).any())
    model_dir.mkdir(parents=True, exist_ok=True)
    model.save_model(str(model_dir / "pm25_weather.json"))
    pd.DataFrame(report).to_csv(model_dir / "metrics_weather.csv", index=False)
    (model_dir / "metadata_weather.json").write_text(json.dumps({
        "weather_model": MODEL, "issue_hour_vn": HOUR, "lag_hours": LAG,
        "weather_run_lag_hours": 9, "features": FEATURES + WX_FEATURES,
        "last_fit_boundary_epoch": t, "gold_hourly_version": int(ver),
    }, indent=2), encoding="utf-8")
    print(f"Đã lưu mô hình vào {model_dir}. MAE test cùng mẫu: {report[0]}")


def predict_weather(spark, session, day, cache, model_dir, dry_run):
    import numpy as np
    import pandas as pd
    import xgboost as xgb
    from delta.tables import DeltaTable

    issue, run = issue_and_run(day)
    meta = json.loads((model_dir / "metadata_weather.json").read_text(encoding="utf-8"))
    if (meta["weather_model"], meta["issue_hour_vn"], meta["lag_hours"],
        meta["weather_run_lag_hours"], meta["features"]) != (MODEL, HOUR, LAG, 9, FEATURES + WX_FEATURES):
        raise ValueError("Mô hình không khớp cấu hình forecast.")

    def check_clock():
        if not dry_run and not issue <= datetime.now(timezone.utc) < issue + timedelta(hours=1):
            raise ValueError("Chỉ ghi dự báo thật từ 10:00 đến trước 11:00. Chạy thử dùng --dry-run.")
    check_clock()
    if not dry_run and issue.timestamp() <= meta["last_fit_boundary_epoch"]:
        raise ValueError("Lượt phát phải sau giai đoạn dùng để chọn mô hình.")

    locations = locations_from_gold(spark)
    path = fetch_day(session, locations, day, cache)
    wx = {(r["location_key"], r["target_timestamp_utc"]): r
          for r in map(json.loads, path.read_text(encoding="utf-8").splitlines())}
    keys, hourly, version = read_hourly(spark, issue, LAG)
    if not any(v is not None and math.isfinite(v) for v in hourly.values()):
        raise ValueError("Không có PM2.5 hợp lệ trong cửa sổ đầu vào.")
    rows = build_features(keys, hourly, issue, LAG)
    for row in rows:
        w = wx.get((row["location_key"], int(row["target_timestamp_utc"].timestamp())))
        if w is None or w["weather_run_epoch"] != int(run.timestamp()) or w["forecast_issued_at_utc"] != int(issue.timestamp()):
            raise ValueError("Thiếu forecast khí tượng đúng run/giờ. Kiểm tra file cache.")
        row.update({c: w[c] for c in WX_FEATURES})

    model_bytes = (model_dir / "pm25_weather.json").read_bytes()
    model = xgb.Booster()
    model.load_model(bytearray(model_bytes))
    preds = np.maximum(model.predict(xgb.DMatrix(pd.DataFrame(rows)[FEATURES + WX_FEATURES].astype("float32"))), 0)
    if not np.isfinite(preds).all():
        raise ValueError("Mô hình trả về kết quả không hợp lệ.")
    # Dùng schema dự báo hiện tại; bổ sung run và biến khí tượng để truy vết.
    from forecast_pm25 import OUTPUT_SCHEMA
    generated = datetime.now(timezone.utc)
    out = []
    for r, p in zip(rows, preds, strict=True):
        out.append({
            **{k: v for k, v in r.items() if k not in ("pm25_avg_24h", "target_day_of_week_vn", "target_month_vn")},
            "forecast_generated_at_utc": generated, "pm25_forecast": float(p),
            "pm25_xgboost": float(p), "selected_method": "xgboost_weather", "used_method": "xgboost_weather",
            "gold_hourly_version": version, "model_id": sha256(model_bytes).hexdigest(), "weather_run_utc": run,
        })
    df = spark.createDataFrame(out, OUTPUT_SCHEMA + ", weather_run_utc TIMESTAMP, "
                               + ", ".join(f"{v} DOUBLE" for v in WX_FEATURES))
    print(f"Đã tạo {len(out)} dự báo | Gold hourly v{version} | run khí tượng {run}")
    if dry_run:
        df.select("location_key", "target_date_vn", "target_hour_vn", "pm25_forecast").show(12)
        print("Chạy thử: không ghi bảng dự báo.")
    else:
        check_clock()
        if not DeltaTable.isDeltaTable(spark, OUT):
            df.write.format("delta").mode("errorifexists").save(OUT)
        else:
            (DeltaTable.forPath(spark, OUT).alias("t")
             .merge(df.alias("s"), " AND ".join(f"t.{k} = s.{k}" for k in KEYS))
             .whenNotMatchedInsertAll().execute())
        print("Đã lưu dự báo:", OUT)


def main():
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry
    from gold_air_quality_hourly_initial import create_spark

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache-dir", type=Path, default=WORK / "data/open_meteo_forecast_runs")
    parser.add_argument("--model-dir", type=Path, default=WORK / "models/pm25_xgboost_weather_10h")
    commands = parser.add_subparsers(dest="command", required=True)
    fetch = commands.add_parser("fetch")
    fetch.add_argument("--from-date", type=date.fromisoformat, required=True)
    fetch.add_argument("--to-date", type=date.fromisoformat, required=True)
    commands.add_parser("train")
    predict = commands.add_parser("predict")
    predict.add_argument("--issue-date", type=date.fromisoformat)
    predict.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.command == "fetch" and args.from_date > args.to_date:
        parser.error("--from-date phải trước hoặc bằng --to-date.")

    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        with requests.Session() as session:
            session.mount("https://", HTTPAdapter(max_retries=Retry(
                total=2, backoff_factor=2, status_forcelist=[500, 502, 503, 504]
            )))
            if args.command == "fetch":
                locations = locations_from_gold(spark)
                for offset in range((args.to_date - args.from_date).days + 1):
                    fetch_day(session, locations, args.from_date + timedelta(days=offset), args.cache_dir)
            elif args.command == "train":
                train_weather(spark, args.cache_dir, args.model_dir)
            else:
                predict_weather(spark, session, args.issue_date or datetime.now(VN_TZ).date(),
                                args.cache_dir, args.model_dir, args.dry_run)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
