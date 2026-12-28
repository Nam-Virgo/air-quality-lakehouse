"""PM2.5 trọn ngày Việt Nam: tải khí tượng, train, dự báo, chấm và xuất CSV."""
import argparse
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
import json
import math
from pathlib import Path
from tempfile import NamedTemporaryFile

from forecast_pm25 import FEATURES, OUTPUT_SCHEMA, VN_TZ, build_features, read_hourly, select_prediction
from pm25_open_meteo_forecast import (
    API, KEYS, MODEL, WEATHER, WX_FEATURES, WX_SCHEMA, fit, locations_from_gold, parse_weather,
)

WORK = Path("/home/jovyan/work")
CACHE = WORK / "data/open_meteo_full_day_runs"
MODELS = WORK / "models/pm25_full_day"
DATA = WORK / "data"
VARIANTS = ("hybrid", "forecast_weather", "historical_weather")
TABLES = {name: f"s3a://air-quality/gold/pm25_full_day_{name}_hourly" for name in VARIANTS}
WINDOW = "vn_calendar_day_00_to_23"
UTC = timezone.utc
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)


def day_window(day):
    """Mốc danh nghĩa 23h hôm trước; +1..+24 là 00h..23h ngày đích."""
    start = datetime.combine(day, time.min, VN_TZ).astimezone(UTC)
    origin = start - HOUR
    weather_run = datetime.combine(day - DAY, time(6), UTC)
    return origin, start, start + 23 * HOUR, weather_run


def days_between(first, last):
    return (first + i * DAY for i in range((last - first).days + 1))


def make_session():
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry

    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=Retry(
        total=2, backoff_factor=2, status_forcelist=[500, 502, 503, 504]
    )))
    return session


def fetch_day(session, locations, day):
    origin, _, _, run = day_window(day)
    if datetime.now(UTC) < run:
        raise ValueError(f"Chưa đến giờ khởi tạo bản tin cho ngày {day}.")
    path = CACHE / f"{day}.jsonl"
    if path.is_file():
        return
    rows = []
    for i in range(0, len(locations), 10):
        batch = locations[i:i + 10]
        response = session.get(API, params={
            "latitude": ",".join(str(loc.latitude) for loc in batch),
            "longitude": ",".join(str(loc.longitude) for loc in batch),
            "run": run.strftime("%Y-%m-%dT%H:%M"), "models": MODEL,
            "hourly": ",".join(WEATHER), "timezone": "GMT", "wind_speed_unit": "ms",
            "forecast_days": 3,
        }, timeout=60)
        if not response.ok:
            raise RuntimeError(f"API khí tượng HTTP {response.status_code}: {day}, run {run}. {response.text[:250]}")
        rows.extend(parse_weather(response.json(), batch, origin, run))
    CACHE.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=CACHE, suffix=".tmp", delete=False) as file:
        temp = Path(file.name)
    try:
        temp.write_text("".join(json.dumps(row, allow_nan=False) + "\n" for row in rows), encoding="utf-8")
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)
    print(f"Đã tải khí tượng ngày {day}: {len(rows):,} dòng", flush=True)


def read_weather(day):
    origin, start, end, run = day_window(day)
    path = CACHE / f"{day}.jsonl"
    if not path.is_file():
        raise FileNotFoundError(f"Chưa có cache {path.name}; chạy fetch cho ngày {day}.")
    wanted = {int((start + i * HOUR).timestamp()) for i in range(24)}
    by_location = {}
    rows = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        location, issued, target = (row[key] for key in KEYS)
        key = location, target
        if (not location or key in rows or target not in wanted
                or issued != int(origin.timestamp()) or row["weather_run_epoch"] != int(run.timestamp())):
            raise ValueError(f"Cache {path.name} bị sai hoặc trùng mốc; kiểm tra lại file.")
        # JSON có thể trả độ ẩm hoặc lượng mưa dưới dạng số nguyên. Spark
        # yêu cầu float Python cho DoubleType khi tạo DataFrame từ cache.
        for field in WX_FEATURES:
            value = row.get(field)
            if type(value) not in (int, float) or not math.isfinite(value):
                raise ValueError(f"Cache {path.name}: {field} không hợp lệ tại {location}, giờ {target}.")
            row[field] = float(value)
        by_location.setdefault(location, set()).add(target)
        rows[key] = row
    if not by_location or any(hours != wanted for hours in by_location.values()):
        raise ValueError(f"Cache {path.name} chưa đủ 24 giờ cho mỗi địa điểm.")
    return rows


def read_gold(spark):
    from evaluate_pm25_forecast import read_snapshot
    from gold_air_quality_hourly_initial import GOLD_PATH

    return read_snapshot(spark, GOLD_PATH)


def check_gold_hour(hourly, timestamp):
    from pyspark.sql import functions as F

    if not hourly.where(F.col("timestamp_utc") == F.lit(timestamp)).take(1):
        raise RuntimeError(f"Gold chưa có mốc {timestamp.astimezone(VN_TZ):%d/%m/%Y %H:%M} giờ VN.")


def train(spark, forecast_train_from, validation_from, test_from, test_through):
    import numpy as np
    import pandas as pd
    import xgboost as xgb
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    from evaluate_pm25_forecast import valid_pm25
    from gold_pm25_training import build_training
    from train_pm25_xgboost import evaluate_hybrid

    hourly, version = read_gold(spark)
    check_gold_hour(hourly, day_window(test_through)[2])
    # Nạp cache bằng driver vì file nằm trên volume của Jupyter/Airflow.
    wx = spark.createDataFrame(
        (row for day in days_between(forecast_train_from, test_through) for row in read_weather(day).values()),
        WX_SCHEMA,
    )
    for key in KEYS[1:]:
        wx = wx.withColumn(key, F.timestamp_seconds(key))
    # Gold giữ toàn bộ lịch sử trước mốc test cuối. Ngày bắt đầu cache khí tượng
    # chỉ giới hạn mô hình train bằng bản tin dự báo, không giới hạn Gold.
    source = hourly.where(F.col("timestamp_utc") <= F.lit(day_window(test_through)[2]))
    samples = build_training(source.select("location_key", "timestamp_utc", "pm2_5"), 23, 0)
    samples = samples.where(valid_pm25("label_pm25"))
    samples = samples.persist(StorageLevel.DISK_ONLY)
    try:
        day = F.col("target_date_vn")
        train_rows = samples.where(day < F.lit(validation_from))
        evaluation = samples.where(day >= F.lit(validation_from)).join(wx, KEYS, "inner")
        history = source.where(
            F.col("weather_quality_ok") & (F.col("timestamp_utc") < F.lit(day_window(validation_from)[1]))
        ).select(
            "location_key", F.col("timestamp_utc").alias(KEYS[2]),
            *(F.col(c).alias("wx_" + c) for c in WEATHER),
        ).dropna(subset=WX_FEATURES)

        def pandas(frame, columns):
            return frame.select(*(F.col(c).cast("float").alias(c) for c in columns)).toPandas()

        columns = [*FEATURES, *WX_FEATURES, "pm25_same_hour", "label_pm25"]
        val = pandas(evaluation.where(day < F.lit(test_from)), columns)
        test = pandas(evaluation.where(day >= F.lit(test_from)), columns)
        if val.empty or test.empty:
            raise ValueError("Validation hoặc test không có mẫu ghép được.")
        forecast_train = train_rows.where(day >= F.lit(forecast_train_from))
        sets = (
            ("hybrid", train_rows, FEATURES, None),
            ("forecast_weather", forecast_train.join(wx, KEYS, "inner"),
             FEATURES + WX_FEATURES, forecast_train_from),
            ("historical_weather", train_rows.join(history, ["location_key", KEYS[2]], "inner"),
             FEATURES + WX_FEATURES, None),
        )
        stats = []
        for variant, rows, features, first_day in sets:
            data = pandas(rows, [*features, "label_pm25"])
            if data.empty:
                raise ValueError(f"Tập train của {variant} rỗng.")
            n_train = len(data)
            model = fit(data, val, features)
            del data
            pred = np.maximum(model.predict(xgb.DMatrix(test[features])), 0)
            metadata = {
                "window": WINDOW, "variant": variant, "features": features,
                "weather_model": MODEL if variant != "hybrid" else None,
                "gold_hourly_version": int(version),
                "train_from": str(first_day) if first_day is not None else None,
                "training_scope": "forecast_cache" if first_day is not None else "all_available_gold",
                "validation_from": str(validation_from), "test_from": str(test_from),
                "test_through": str(test_through),
            }
            if variant == "hybrid":
                val_pred = np.maximum(model.predict(xgb.DMatrix(val[features])), 0)
                methods, metrics = evaluate_hybrid(val, val_pred, test, pred)
                metadata["methods_by_horizon"] = methods
                mae = metrics[0]["test_mae_hybrid"]
            else:
                mae = float(np.abs(test["label_pm25"].to_numpy() - pred).mean())
            folder = MODELS / variant
            folder.mkdir(parents=True, exist_ok=True)
            model.save_model(str(folder / "model.json"))
            (folder / "metadata.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
            stats.append({"model_name": variant, "n_train": n_train, "n_validation": len(val),
                          "n_test": len(test), "mae": mae})
            scope = f"từ {first_day}" if first_day is not None else "từ đầu dữ liệu Gold"
            print(f"{variant}: train {n_train:,} dòng ({scope}, trước {validation_from}), MAE test {mae:.3f}",
                  flush=True)
        pd.DataFrame(stats).to_csv(MODELS / "metrics_common_test.csv", index=False)
    finally:
        samples.unpersist()


def predict(spark, day, dry_run):
    import numpy as np
    import pandas as pd
    import xgboost as xgb
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if not dry_run and day != datetime.now(VN_TZ).date():
        raise ValueError("Chỉ ghi dự báo trọn ngày cho ngày hôm nay theo giờ VN.")
    if not dry_run:
        for name, path in TABLES.items():
            if DeltaTable.isDeltaTable(spark, path):
                if "forecast_date_vn" in spark.read.format("delta").load(path).columns:
                    raise RuntimeError(f"Bảng {name} còn cột cũ. Chạy drop-gold-date --apply trước.")
    origin, _, _, run = day_window(day)
    hourly, _ = read_gold(spark)
    check_gold_hour(hourly, origin)
    locations, history, version = read_hourly(spark, origin, 0)
    rows = build_features(locations, history, origin, 0)
    if not any(row["pm25_hours_24h"] for row in rows):
        raise RuntimeError("Không có dữ liệu PM2.5 đến 23h hôm trước.")
    staged = {}
    for variant in VARIANTS:
        folder = MODELS / variant
        metadata = json.loads((folder / "metadata.json").read_text(encoding="utf-8"))
        expected = FEATURES if variant == "hybrid" else FEATURES + WX_FEATURES
        if (metadata["window"], metadata["variant"], metadata["features"]) != (WINDOW, variant, expected):
            raise ValueError(f"Sai model trọn ngày: {variant}.")
        if not dry_run and day <= date.fromisoformat(metadata["test_through"]):
            raise ValueError("Ngày dự báo thật phải sau ngày cuối tập test.")
        if not dry_run and DeltaTable.isDeltaTable(spark, TABLES[variant]):
            existing = spark.read.format("delta").load(TABLES[variant])
            if existing.where(F.col(KEYS[1]) == F.lit(origin)).take(1):
                print(f"{variant} đã có lượt {day}, giữ nguyên.", flush=True)
                continue
        staged[variant] = metadata, (folder / "model.json").read_bytes()
    if not staged:
        return
    weather = {}
    if any(v != "hybrid" for v in staged):
        with make_session() as session:
            fetch_day(session, locations_from_gold(spark), day)
        weather = read_weather(day)
    for variant, (meta, blob) in staged.items():
        live_rows = [dict(row) for row in rows]
        if variant != "hybrid":
            for row in live_rows:
                key = row["location_key"], int(row[KEYS[2]].timestamp())
                if key not in weather:
                    raise ValueError(f"Thiếu bản tin tại {key}.")
                row.update({c: weather[key][c] for c in WX_FEATURES})
        model = xgb.Booster()
        model.load_model(bytearray(blob))
        pred = np.maximum(model.predict(xgb.DMatrix(pd.DataFrame(live_rows)[meta["features"]].astype("float32"))), 0)
        if not np.isfinite(pred).all():
            raise RuntimeError(f"Giá trị dự báo của {variant} không hợp lệ.")
        generated = datetime.now(UTC)
        result = []
        for row, value in zip(live_rows, pred, strict=True):
            selected = meta["methods_by_horizon"][str(row["horizon_hours"])] if variant == "hybrid" else "xgboost"
            used, value_used = select_prediction(selected, row, float(value))
            result.append({**row, "forecast_generated_at_utc": generated,
                           "pm25_forecast": float(value_used), "pm25_xgboost": float(value),
                           "selected_method": selected, "used_method": used,
                           "gold_hourly_version": version, "model_id": sha256(blob).hexdigest(),
                           "weather_run_utc": run if variant != "hybrid" else None})
        df = spark.createDataFrame(result, OUTPUT_SCHEMA + ", weather_run_utc TIMESTAMP")
        print(f"{variant}: ngày {day}, 00:00–23:00, {len(result):,} dòng.", flush=True)
        if dry_run:
            df.select("location_key", "target_hour_vn", "pm25_forecast").show(4)
        elif not DeltaTable.isDeltaTable(spark, TABLES[variant]):
            df.write.format("delta").mode("errorifexists").save(TABLES[variant])
        else:
            (DeltaTable.forPath(spark, TABLES[variant]).alias("t")
             .merge(df.alias("s"), " AND ".join(f"t.{k} = s.{k}" for k in KEYS))
             .whenNotMatchedInsertAll().execute())


def evaluate(spark, day):
    from pyspark.sql import functions as F

    from evaluate_pm25_forecast import check_unique, evaluate_openaq, match_actuals, read_snapshot, show_scores

    origin, start, end, _ = day_window(day)
    hourly, _ = read_gold(spark)
    check_gold_hour(hourly, end)
    actuals = (hourly.where(F.col("timestamp_utc").between(F.lit(start), F.lit(end)))
               .select("location_key", F.col("timestamp_utc").alias(KEYS[2]), F.col("pm2_5").alias("pm25_actual")))
    check_unique(actuals, ["location_key", KEYS[2]], "Gold hourly")
    as_of = datetime.now(UTC)
    for variant, path in TABLES.items():
        df, _ = read_snapshot(spark, path)
        df = df.where(F.col("target_date_vn").cast("string") == day.isoformat())
        if not df.take(1):
            raise RuntimeError(f"Chưa có dự báo {variant} cho ngày {day}.")
        check_unique(df, ["location_key", KEYS[2]], variant)
        stem = f"pm25_full_day_{day}_{variant}"
        output = DATA / "pm25_full_day_evaluation"
        details = match_actuals(df, actuals, as_of).cache()
        try:
            show_scores(details, "OpenWeather", stem, output)
        finally:
            details.unpersist()
        evaluate_openaq(spark, df, actuals, origin, as_of, stem, output)


def export(spark, day):
    from pyspark.sql import functions as F

    from export_powerbi_csv import write_csv

    all_rows = None
    for variant, path in TABLES.items():
        df = spark.read.format("delta").load(path)
        if not df.where(F.col("target_date_vn").cast("string") == day.isoformat()).take(1):
            raise RuntimeError(f"Chưa có kết quả {variant} ngày {day}; giữ CSV cũ.")
        df = df.select(
            F.lit(variant).alias("model_name"), "location_key",
            "target_date_vn",
            "target_hour_vn",
            F.date_format(F.from_utc_timestamp(KEYS[2], VN_TZ.key), "yyyy-MM-dd HH:mm:ss").alias("target_datetime_vn"),
            F.date_format(F.from_utc_timestamp("forecast_generated_at_utc", VN_TZ.key),
                          "yyyy-MM-dd HH:mm:ss").alias("generated_datetime_vn"),
            "horizon_hours", "pm25_forecast", "used_method",
        )
        all_rows = df if all_rows is None else all_rows.unionByName(df)
    write_csv(all_rows, DATA / "pm25_full_day_forecasts.csv")


def drop_gold_date(spark, apply):
    """Kiểm tra hoặc xóa cột ngày trùng ngay trên ba bảng Gold hiện tại."""
    from pyspark.sql import functions as F

    pending = []
    for name, path in TABLES.items():
        table = f"delta.`{path}`"
        old = spark.read.format("delta").load(path)
        if "target_date_vn" not in old.columns:
            raise RuntimeError(f"Bảng {name} thiếu target_date_vn.")
        if "forecast_date_vn" not in old.columns:
            print(f"{name}: đã bỏ cột cũ.", flush=True)
            continue
        detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
        if "forecast_date_vn" in detail.partitionColumns:
            raise RuntimeError(f"{name}: không thể xóa cột phân vùng bằng lệnh này.")
        if old.where(
            F.col("target_date_vn").isNull()
            | ~F.col("target_date_vn").eqNullSafe(F.col("forecast_date_vn"))
        ).take(1):
            raise RuntimeError(f"Hai cột ngày của {name} không trùng nhau hoặc có ngày trống.")
        mode = detail.properties.get("delta.columnMapping.mode", "none")
        if mode not in ("none", "name", "id"):
            raise RuntimeError(f"{name}: chế độ column mapping không nhận diện được: {mode}.")
        count = old.count()
        pending.append((name, path, table, mode, count, detail.minReaderVersion, detail.minWriterVersion))
        print(f"{name}: {count:,} dòng, column mapping={mode}, đủ điều kiện xóa.", flush=True)

    if not apply:
        print("Chỉ kiểm tra, chưa sửa bảng. Thêm --apply để xóa cột.", flush=True)
        return

    for name, path, table, mode, count, reader, writer in pending:
        if mode == "none":
            spark.sql(f"""ALTER TABLE {table} SET TBLPROPERTIES (
                'delta.minReaderVersion' = '{max(reader, 2)}',
                'delta.minWriterVersion' = '{max(writer, 5)}',
                'delta.columnMapping.mode' = 'name'
            )""")
        spark.sql(f"ALTER TABLE {table} DROP COLUMN forecast_date_vn")
        current = spark.read.format("delta").load(path)
        if "forecast_date_vn" in current.columns or current.count() != count:
            raise RuntimeError(f"Kiểm tra sau khi xóa không đạt: {name}.")
        print(f"{name}: đã xóa forecast_date_vn, giữ nguyên {count:,} dòng.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)
    drop = sub.add_parser("drop-gold-date")
    drop.add_argument("--apply", action="store_true")
    fetch = sub.add_parser("fetch")
    fetch.add_argument("--from-date", required=True, type=date.fromisoformat)
    fetch.add_argument("--to-date", required=True, type=date.fromisoformat)
    training = sub.add_parser("train")
    training.add_argument(
        "--forecast-train-from", "--train-from", required=True, type=date.fromisoformat,
        help="Ngày bắt đầu train bản dùng khí tượng dự báo. Hai bản còn lại lấy Gold trước validation.",
    )
    for flag in ("validation-from", "test-from", "test-through"):
        training.add_argument(f"--{flag}", required=True, type=date.fromisoformat)
    for mode in ("predict", "evaluate", "export"):
        command = sub.add_parser(mode)
        command.add_argument("--date", required=True, type=date.fromisoformat, help="Ngày 00h–23h cần xem.")
        if mode == "predict":
            command.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.mode == "fetch" and args.from_date > args.to_date:
        parser.error("--from-date phải trước hoặc bằng --to-date.")
    if args.mode == "train" and not (
        args.forecast_train_from < args.validation_from < args.test_from <= args.test_through
    ):
        parser.error("Cần --forecast-train-from < --validation-from < --test-from <= --test-through.")
    from gold_air_quality_hourly_initial import create_spark
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.mode == "fetch":
            locations = locations_from_gold(spark)
            with make_session() as session:
                for day in days_between(args.from_date, args.to_date):
                    fetch_day(session, locations, day)
        elif args.mode == "train":
            train(spark, args.forecast_train_from, args.validation_from, args.test_from, args.test_through)
        elif args.mode == "drop-gold-date":
            drop_gold_date(spark, args.apply)
        elif args.mode == "predict":
            predict(spark, args.date, args.dry_run)
        elif args.mode == "evaluate":
            evaluate(spark, args.date)
        else:
            export(spark, args.date)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
