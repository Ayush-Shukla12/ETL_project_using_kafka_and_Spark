from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "you",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="crypto_etl_realtime",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="@every 10m",  # run every 10 minutes
    catchup=False,
) as dag:

    # 1. Start scraper (run a short run that scrapes once and exits)
    run_scraper = BashOperator(
        task_id="run_scraper_once",
        bash_command="python C:/path/to/etl_realtime_pipeline/scraper/scraper.py 10 & sleep 20; pkill -f scraper.py || true"
    )

    # 2. Start spark job (submit via spark-submit)
    run_spark = BashOperator(
        task_id="run_spark_stream",
        bash_command="spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2,org.postgresql:postgresql:42.3.3 C:/path/to/etl_realtime_pipeline/spark/spark_streaming.py"
    )

    run_scraper >> run_spark