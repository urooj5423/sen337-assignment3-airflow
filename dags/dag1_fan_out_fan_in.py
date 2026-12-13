import os, csv, random
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

BASE = os.environ.get("DAG_OUTPUT_DIR", os.path.join(os.path.dirname(__file__), "output"))
RAW = os.path.join(BASE, "sales_raw.csv")

def generate_data():
    os.makedirs(BASE, exist_ok=True)
    with open(RAW, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["item", "qty", "price"])
        for i in range(50):
            w.writerow([f"item{i}", random.choice([1, 2, 3, ""]), random.randint(100, 500)])

def clean_data():
    with open(RAW) as f:
        rows = [r for r in csv.DictReader(f) if r["qty"]]
    print(f"{len(rows)} clean rows")

def count_rows():
    with open(RAW) as f:
        print("total rows:", sum(1 for _ in f) - 1)

def check_columns():
    with open(RAW) as f:
        print("columns:", next(csv.reader(f)))

def write_report():
    with open(os.path.join(BASE, "report1.txt"), "w") as f:
        f.write("DAG1 finished\n")

with DAG(
    dag_id="cafe_fan_out_fan_in",
    description="Generate sales CSV, run 3 checks in parallel, join into a report",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
) as dag:
    t1 = PythonOperator(task_id="generate_data", python_callable=generate_data)
    t2 = PythonOperator(task_id="clean_data", python_callable=clean_data)
    t3 = PythonOperator(task_id="count_rows", python_callable=count_rows)
    t4 = PythonOperator(task_id="check_columns", python_callable=check_columns)
    t5 = PythonOperator(task_id="write_report", python_callable=write_report,
                        trigger_rule=TriggerRule.ALL_DONE)   # chalta hai chahe parallel task fail ho

    t1 >> [t2, t3, t4] >> t5