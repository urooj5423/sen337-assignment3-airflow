import random
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

def ingest():
    return 100                      # return value XCom mein automatically chali jati hai

def validate(ti):
    n = ti.xcom_pull(task_ids="ingest")
    if n <= 0:
        raise ValueError("no data")
    print("rows ok:", n)

def score():
    return round(random.uniform(0.5, 1.0), 2)   # fake model accuracy

def evaluate(ti):
    acc = ti.xcom_pull(task_ids="score_model")
    print("accuracy:", acc)
    return acc

def choose_path(ti):
    acc = ti.xcom_pull(task_ids="evaluate")
    return "promote_model" if acc >= 0.75 else "reject_model"

def promote(): print("model promoted")
def reject(): print("model rejected")

default_args = {"retries": 2, "retry_delay": timedelta(seconds=10)}

with DAG(
    dag_id="model_branching_pipeline",
    description="Ingest, validate, score, evaluate, then promote or reject",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
) as dag:
    ingest_t = PythonOperator(task_id="ingest", python_callable=ingest)
    validate_t = PythonOperator(task_id="validate", python_callable=validate)
    score_t = PythonOperator(task_id="score_model", python_callable=score)
    eval_t = PythonOperator(task_id="evaluate", python_callable=evaluate)
    branch_t = BranchPythonOperator(task_id="choose_path", python_callable=choose_path)
    promote_t = PythonOperator(task_id="promote_model", python_callable=promote)
    reject_t = PythonOperator(task_id="reject_model", python_callable=reject)
    end_t = EmptyOperator(task_id="end", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)

    ingest_t >> validate_t >> score_t >> eval_t >> branch_t >> [promote_t, reject_t] >> end_t