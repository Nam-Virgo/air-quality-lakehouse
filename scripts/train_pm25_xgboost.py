# Huấn luyện một mô hình XGBoost chung cho 24 mốc dự báo PM2.5.
import argparse
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import xgboost as xgb
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from gold_air_quality_hourly_initial import create_spark
from gold_pm25_training import TRAINING_PATH

ISSUE = "forecast_issued_at_utc"
TARGET = "target_timestamp_utc"
LABEL = "label_pm25"
SAME_HOUR = "pm25_same_hour"
FEATURES = [
    "pm25_latest", "pm25_avg_24h", "pm25_hours_24h", "horizon_hours",
    "target_hour_vn", "target_day_of_week_vn", "target_month_vn",
]


def read_splits(spark):
    version = DeltaTable.forPath(spark, TRAINING_PATH).history(1).select("version").first()["version"]
    print("Phiên bản tập train đang đọc:", version)
    data = spark.read.format("delta").option("versionAsOf", version).load(TRAINING_PATH)
    if not {SAME_HOUR, "availability_lag_hours"} <= set(data.columns):
        raise RuntimeError("Hãy tạo lại tập train bằng bản gold_pm25_training.py mới.")
    settings = data.select(
        "availability_lag_hours",
        F.hour(F.from_utc_timestamp(ISSUE, "Asia/Ho_Chi_Minh")).alias("issue_hour_vn"),
    ).distinct().take(2)
    if len(settings) != 1 or None in settings[0]:
        raise RuntimeError("Tập train cần có đúng một giờ phát và một độ trễ.")
    config = settings[0].asDict()
    # Chia 70/15/15 theo các mốc phát, giữ các địa điểm cùng mốc trong cùng một tập.
    issues = [
        row[0] for row in data.select(F.col(ISSUE).cast("long").alias("seconds"))
        .where(F.col("seconds").isNotNull()).distinct().orderBy("seconds").collect()
    ]
    if len(issues) < 10:
        raise RuntimeError("Cần ít nhất 10 mốc phát để chia theo thời gian.")
    val_start, test_start = issues[len(issues) * 70 // 100], issues[len(issues) * 85 // 100]
    issue, target = F.col(ISSUE).cast("long"), F.col(TARGET).cast("long")
    cuts = {
        "train": (issue < val_start) & (target < val_start),
        "validation": (issue >= val_start) & (issue < test_start) & (target < test_start),
        "test": issue >= test_start,
    }
    # Chỉ lấy cột cần thiết; giữ float32 để giảm bộ nhớ.
    fields = [F.col(c).cast("float").alias(c) for c in [*FEATURES, LABEL, SAME_HOUR]]
    splits = {}
    for name, condition in cuts.items():
        splits[name] = data.where(condition).select(*fields).toPandas()
        if splits[name].empty:
            raise RuntimeError(f"Tập {name} rỗng sau khi chia theo thời gian.")
        print(f"Số mẫu {name}: {len(splits[name]):,}")
    boundaries = {
        "validation_start_utc": pd.Timestamp(val_start, unit="s", tz="UTC").isoformat(),
        "test_start_utc": pd.Timestamp(test_start, unit="s", tz="UTC").isoformat(),
    }
    print("Mốc bắt đầu validation (UTC):", boundaries["validation_start_utc"])
    print("Mốc bắt đầu test (UTC):", boundaries["test_start_utc"])
    return splits, version, boundaries, config


def make_matrix(frame):
    return xgb.DMatrix(frame[FEATURES], label=frame[LABEL], missing=np.nan)


def score_test(test, predicted):
    actual = test[LABEL].to_numpy()
    latest = test["pm25_latest"].to_numpy()
    has_latest = np.isfinite(latest)
    horizon = test["horizon_hours"].to_numpy()
    model_error = np.abs(actual - predicted)
    baseline_error = np.abs(actual - latest)

    def mean_on(errors, mask):
        return float(errors[mask].mean()) if mask.any() else None

    def metrics(mask, hours):
        common = mask & has_latest
        missing = mask & ~has_latest
        return {
            "horizon_hours": hours,
            "n_test": int(mask.sum()),
            "n_with_baseline": int(common.sum()),
            "n_without_history": int(missing.sum()),
            "mae_xgboost_all": mean_on(model_error, mask),
            "mae_xgboost_comparable": mean_on(model_error, common),
            "mae_baseline_comparable": mean_on(baseline_error, common),
            "mae_xgboost_no_history": mean_on(model_error, missing),
        }

    overall = metrics(np.ones(len(test), dtype=bool), "all")
    by_hour = [metrics(horizon == h, h) for h in range(1, 25)]
    return overall, by_hour


def candidate_predictions(frame, prediction):
    latest = frame["pm25_latest"].to_numpy()
    same_hour = frame[SAME_HOUR].to_numpy()
    # Nếu baseline thiếu dữ liệu, vẫn dự báo: cùng giờ → gần nhất → XGBoost.
    latest_or_model = np.where(np.isfinite(latest), latest, prediction)
    same_hour_or_latest = np.where(np.isfinite(same_hour), same_hour, latest_or_model)
    return {
        "xgboost": prediction,
        "latest": latest_or_model,
        "same_hour": same_hour_or_latest,
    }


def evaluate_hybrid(validation, val_preds, test, test_preds):
    val_h = validation["horizon_hours"].to_numpy()
    test_h = test["horizon_hours"].to_numpy()
    val_y, test_y = validation[LABEL].to_numpy(), test[LABEL].to_numpy()
    val_candidates = candidate_predictions(validation, val_preds)
    test_candidates = candidate_predictions(test, test_preds)
    selected = {}
    hybrid = test_preds.copy()
    rows = []

    for h in range(1, 25):
        val_mask, test_mask = val_h == h, test_h == h
        val_scores = {
            name: float(np.abs(p[val_mask] - val_y[val_mask]).mean())
            for name, p in val_candidates.items()
        } if val_mask.any() else {}
        # Khi bằng điểm, ưu tiên XGBoost; không dùng test để chọn.
        method = min(val_scores, key=val_scores.get) if val_scores else "xgboost"
        selected[str(h)] = method
        hybrid[test_mask] = test_candidates[method][test_mask]
        rows.append({
            "horizon_hours": h,
            "selected_on_validation": method,
            "n_validation": int(val_mask.sum()),
            **{f"val_mae_{name}": val_scores.get(name) for name in val_candidates},
        })

    def mae(predictions, mask):
        return float(np.abs(predictions[mask] - test_y[mask]).mean()) if mask.any() else None

    for row in [{"horizon_hours": "all"}, *rows]:
        h = row["horizon_hours"]
        mask = np.ones(len(test), dtype=bool) if h == "all" else test_h == h
        row.update(
            n_test=int(mask.sum()),
            n_with_same_hour=int((mask & np.isfinite(test[SAME_HOUR].to_numpy())).sum()),
            **{f"test_mae_{name}": mae(p, mask) for name, p in test_candidates.items()},
            test_mae_hybrid=mae(hybrid, mask),
        )
        if h == "all":
            overall = row
    return selected, [overall, *rows]


def main():
    parser = argparse.ArgumentParser(description="Train và đánh giá XGBoost dự báo PM2.5.")
    parser.add_argument("--output-dir", default="/home/jovyan/work/models/pm25_xgboost")
    parser.add_argument("--threads", type=int, default=min(4, os.cpu_count() or 1))
    args = parser.parse_args()
    if args.threads < 1:
        parser.error("--threads phải lớn hơn hoặc bằng 1.")

    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        splits, version, boundaries, config = read_splits(spark)
    finally:
        spark.stop()

    train = make_matrix(splits.pop("train"))
    validation_frame = splits.pop("validation")
    validation = make_matrix(validation_frame)
    params = {
        "objective": "reg:squarederror",
        "eval_metric": "mae",
        "tree_method": "hist",
        "learning_rate": 0.06,
        "max_depth": 6,
        "subsample": 0.85,
        "colsample_bytree": 0.9,
        "nthread": args.threads,
        "seed": 42,
    }
    print("Đang huấn luyện XGBoost; dùng validation để chọn số vòng.")
    model = xgb.train(
        params, train, num_boost_round=600, evals=[(validation, "validation")],
        early_stopping_rounds=30, verbose_eval=False,
    )
    best_rounds = model.best_iteration + 1
    best_validation_mae = float(model.best_score)
    model = model[:best_rounds]
    val_preds = np.maximum(model.predict(validation), 0)
    del train, validation

    test = splits.pop("test")
    test_preds = np.maximum(model.predict(make_matrix(test)), 0)
    overall, by_hour = score_test(test, test_preds)
    selected, comparison = evaluate_hybrid(validation_frame, val_preds, test, test_preds)
    output = Path(args.output_dir)
    output.mkdir(parents=True, exist_ok=True)
    model.save_model(str(output / "pm25_xgboost.json"))
    pd.DataFrame([overall, *by_hour]).to_csv(output / "metrics_by_horizon.csv", index=False)
    pd.DataFrame(comparison).to_csv(output / "metrics_hybrid_by_horizon.csv", index=False)
    metadata = {
        "forecast_config": config,
        "methods_by_horizon": selected,
        "baseline_fallback": {"latest": ["xgboost"], "same_hour": ["latest", "xgboost"]},
        "hybrid_test_metrics": comparison[0],
        "training_table": TRAINING_PATH,
        "training_delta_version": int(version),
        "features": FEATURES,
        "label": LABEL,
        "split_boundaries": boundaries,
        "best_rounds": best_rounds,
        "best_validation_mae": best_validation_mae,
        "clip_predictions_at_zero": True,
        "xgboost_version": xgb.__version__,
        "test_metrics": overall,
    }
    (output / "metadata.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    print("Số vòng được chọn:", best_rounds)
    print("MAE XGBoost trên toàn bộ test:", overall["mae_xgboost_all"])
    print("Số mẫu test có PM2.5 gần nhất:", overall["n_with_baseline"])
    print("MAE XGBoost trên nhóm có PM2.5 gần nhất:", overall["mae_xgboost_comparable"])
    print("MAE dự báo bằng PM2.5 gần nhất trên cùng nhóm:", overall["mae_baseline_comparable"])
    print("Số mẫu test không có lịch sử PM2.5:", overall["n_without_history"])
    print("MAE XGBoost trên nhóm không có lịch sử:", overall["mae_xgboost_no_history"])
    print("MAE phương án kết hợp trên toàn bộ test:", comparison[0]["test_mae_hybrid"])
    print("Phương án chọn trên validation theo từng mốc:", selected)
    print("ĐÃ HOÀN THÀNH HUẤN LUYỆN PM2.5")
    print("Thư mục mô hình và kết quả:", output)


if __name__ == "__main__":
    main()
