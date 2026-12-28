
from datetime import datetime

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


JARS = (
    "/opt/airflow/jars/delta-spark_2.13-4.0.1.jar,"
    "/opt/airflow/jars/delta-storage-4.0.1.jar,"
    "/opt/airflow/jars/hadoop-aws-3.4.1.jar,"
    "/opt/airflow/jars/bundle-2.24.6.jar,"
    "/opt/airflow/jars/wildfly-openssl-1.1.3.Final.jar"
)


with DAG(
    dag_id="air_quality_elt",
    start_date=datetime(2026, 10, 5),
    schedule="0 9 * * *",
    catchup=False,
    tags=["bronze", "silver", "gold", "incremental", "spark"],
) as dag:

    # ============================================================
    # BRONZE - Incremental Load
    # ============================================================

    # 1. OpenAQ Bronze
    incremental_openaq = SparkSubmitOperator(
        task_id="incremental_openaq",
        application="/opt/airflow/scripts/bronze_openaq_incremental.py",
        conn_id="spark_default",
        name="bronze_openaq_incremental",
        deploy_mode="client",
        jars=JARS,
        verbose=True,
    )

    # 2. Open-Meteo Bronze
    incremental_open_meteo = SparkSubmitOperator(
        task_id="incremental_open_meteo",
        application="/opt/airflow/scripts/bronze_open_meteo_incremental.py",
        conn_id="spark_default",
        name="bronze_open_meteo_incremental",
        deploy_mode="client",
        jars=JARS,
        verbose=True,
    )

    # 3. OpenWeather Bronze
    incremental_openweather = SparkSubmitOperator(
        task_id="incremental_openweather",
        application="/opt/airflow/scripts/bronze_openweather_incremental.py",
        conn_id="spark_default",
        name="bronze_openweather_incremental",
        deploy_mode="client",
        jars=JARS,
        verbose=True,
    )

    # ============================================================
    # SILVER - Incremental Transformation
    # ============================================================

    # 4. OpenAQ Silver
    silver_openaq = SparkSubmitOperator(
        task_id="silver_openaq_incremental",
        application="/opt/airflow/scripts/silver_openaq_incremental.py",
        conn_id="spark_default",
        name="silver_openaq_incremental",
        deploy_mode="client",
        jars=JARS,
        verbose=True,
    )

    # 5. Open-Meteo Silver
    silver_open_meteo = SparkSubmitOperator(
        task_id="silver_open_meteo_incremental",
        application="/opt/airflow/scripts/silver_open_meteo_incremental.py",
        conn_id="spark_default",
        name="silver_open_meteo_incremental",
        deploy_mode="client",
        jars=JARS,
        verbose=True,
    )

    # 6. OpenWeather Silver
    silver_openweather = SparkSubmitOperator(
        task_id="silver_openweather_incremental",
        application="/opt/airflow/scripts/silver_openweather_incremental.py",
        conn_id="spark_default",
        name="silver_openweather_incremental",
        deploy_mode="client",
        jars=JARS,
        verbose=True,
    )

    # ============================================================
    # GOLD - Incremental Transformation
    # ============================================================

    gold_air_quality_hourly = SparkSubmitOperator(
        task_id="gold_air_quality_hourly_incremental",
        application="/opt/airflow/scripts/gold_air_quality_hourly_incremental.py",
        conn_id="spark_default",
        name="gold_air_quality_hourly_incremental",
        deploy_mode="client",
        jars=JARS,
        verbose=True,
    )

    gold_air_quality_daily = SparkSubmitOperator(
        task_id="gold_air_quality_daily_incremental",
        application="/opt/airflow/scripts/gold_air_quality_daily_incremental.py",
        conn_id="spark_default",
        name="gold_air_quality_daily_incremental",
        deploy_mode="client",
        jars=JARS,
        verbose=True,
    )

    # ============================================================
    # DEPENDENCIES - Chạy tuần tự
    # ============================================================

    (
        incremental_openaq
        >> incremental_open_meteo
        >> incremental_openweather
        >> silver_openaq
        >> silver_open_meteo
        >> silver_openweather
        >> gold_air_quality_hourly
        >> gold_air_quality_daily
    )
