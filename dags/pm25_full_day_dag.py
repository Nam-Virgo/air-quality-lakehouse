"""Dự báo PM2.5 trọn ngày, chấm hôm qua và xuất CSV cho Power BI."""
from datetime import date, timedelta

import pendulum
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG
from airflow.timetables.trigger import CronTriggerTimetable

TZ = "Asia/Ho_Chi_Minh"
START_DATE = pendulum.datetime(2026, 12, 8, tz=TZ)
FIRST_EVAL_DATE = START_DATE.add(days=1).to_date_string()
JARS = ",".join(
    "/opt/airflow/jars/" + jar
    for jar in (
        "delta-spark_2.13-4.0.1.jar",
        "delta-storage-4.0.1.jar",
        "hadoop-aws-3.4.1.jar",
        "bundle-2.24.6.jar",
        "wildfly-openssl-1.1.3.Final.jar",
    )
)
RUN_DATE = (
    "{{ ((data_interval_end | default(none)) or dag_run.run_after)"
    ".in_timezone('Asia/Ho_Chi_Minh').to_date_string() }}"
)

EVAL_DATE = (
    "{{ ((data_interval_end | default(none)) or dag_run.run_after)"
    ".in_timezone('Asia/Ho_Chi_Minh').subtract(days=1).to_date_string() }}"
)


def spark_job(
    task_id, application, application_args, retries, retry_minutes, timeout_minutes,
    trigger_rule="all_success",
):
    return SparkSubmitOperator(
        task_id=task_id,
        application=f"/opt/airflow/scripts/{application}",
        application_args=application_args,
        conn_id="spark_default",
        name=task_id,
        deploy_mode="client",
        jars=JARS,
        retries=retries,
        retry_delay=timedelta(minutes=retry_minutes),
        execution_timeout=timedelta(minutes=timeout_minutes),
        trigger_rule=trigger_rule,
    )


def den_ngay_danh_gia(run_date):
    if date.fromisoformat(run_date) < date.fromisoformat(FIRST_EVAL_DATE):
        print(f"Chưa đến ngày chấm đầu tiên: {FIRST_EVAL_DATE}")
        return False
    return True


with DAG(
    dag_id="pm25_full_day_daily",
    description="Dự báo 00h–23h ngày hiện tại, chấm ngày hôm qua và xuất CSV.",
    schedule=CronTriggerTimetable("5 10 * * *", timezone=TZ),
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    tags=["pm25", "lakehouse"],
) as forecast_dag:
    du_bao = spark_job(
        "du_bao_ba_ban", "pm25_full_day.py", ["predict", "--date", RUN_DATE],
        retries=3, retry_minutes=8, timeout_minutes=30,
    )
    kiem_tra_ngay = ShortCircuitOperator(
        task_id="kiem_tra_ngay_danh_gia",
        python_callable=den_ngay_danh_gia,
        op_args=[RUN_DATE],
        ignore_downstream_trigger_rules=False,
    )
    danh_gia = spark_job(
        "danh_gia_ba_ban", "pm25_full_day.py", ["evaluate", "--date", EVAL_DATE],
        retries=6, retry_minutes=20, timeout_minutes=30,
    )
    xuat_lich_su = spark_job(
        "xuat_csv_lich_su", "export_powerbi_csv.py", ["history"],
        retries=2, retry_minutes=5, timeout_minutes=30,
        trigger_rule="none_failed_min_one_success",
    )
    xuat_du_bao = spark_job(
        "xuat_csv_du_bao", "pm25_full_day.py", ["export", "--date", RUN_DATE],
        retries=2, retry_minutes=5, timeout_minutes=30,
        trigger_rule="none_failed_min_one_success",
    )

    du_bao >> kiem_tra_ngay >> danh_gia

    # Vẫn xuất CSV nếu bỏ qua đánh giá theo lịch.
    du_bao >> xuat_du_bao
    danh_gia >> xuat_du_bao

    # Xuất CSV dự báo xong mới xuất CSV lịch sử.
    xuat_du_bao >> xuat_lich_su
