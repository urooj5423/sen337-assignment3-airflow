import os
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

BASE = os.environ.get("DAG_OUTPUT_DIR", os.path.join(os.path.dirname(__file__), "output"))

with DAG(
    dag_id="daily_report_idempotent",
    description="Daily report whose file name contains the logical date",
    start_date=datetime(2026, 12, 1),
    schedule="0 6 * * *",          # har roz subah 06:00
    catchup=False,                  # jaan boojh kar: README mein wajah likhni hai
) as dag:
    start = EmptyOperator(task_id="start")
    make_dir = BashOperator(task_id="make_dir", bash_command=f'mkdir -p "{BASE}"')
    write_report = BashOperator(
        task_id="write_report",
        # ">" purani file overwrite karta hai, aur {{ ds }} logical date hai,
        # isliye same date dobara chalane par nayi file nahi banti
        bash_command='echo "Report for {{ ds }}" > "' + BASE + '/report_{{ ds }}.txt"',
    )
    show = BashOperator(task_id="show_report",
                        bash_command='cat "' + BASE + '/report_{{ ds }}.txt"')
    end = EmptyOperator(task_id="end")

    start >> make_dir >> write_report >> show >> end