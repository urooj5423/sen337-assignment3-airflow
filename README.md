# SEN 337 Assignment 3: Airflow DAGs

**Name:** MUHAMMAD UROOJ
**Enrollment Number:** 02-131232-071

## DAGs

**DAG 1: `cafe_fan_out_fan_in`.** It generates a small cafe sales CSV, then runs three checks in parallel (clean rows, count rows, check columns). A final report task joins them using `trigger_rule=all_done`, so it runs even if one parallel task fails. Concepts: fan-out/fan-in, parallel tasks, trigger rule, explicit dependencies with `>>`.

**DAG 2: `model_branching_pipeline`.** It ingests data, validates it, scores a model, evaluates the accuracy and then branches with `BranchPythonOperator` to either `promote_model` (accuracy 0.75 or higher) or `reject_model`. Values move between tasks with XCom, and every task has `retries=2` with `retry_delay=10s`. Concepts: branching, XCom, retries.

**DAG 3: `daily_report_idempotent`.** It runs every day at 06:00 (`0 6 * * *`) and writes `report_<date>.txt` using `BashOperator`. The file name contains the logical date (`{{ ds }}`) and `>` overwrites, so re-running a date replaces the same file instead of creating a duplicate. Concepts: schedule, catchup, idempotency, BashOperator.

**Why `catchup=False` in DAG 3:** this is a daily report, and I do not want a backlog of old runs created when the DAG is first enabled.

## Setup

Requirements: Docker Desktop. Airflow version: **2.10.5**.

```bash
git clone https://github.com/urooj5423/sen337-assignment3-airflow.git
cd sen337-assignment3-airflow
mkdir output
docker compose up -d
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

Open http://localhost:8080 and log in with username `admin` and the password printed above. The three DAGs appear in the list after about a minute. Unpause a DAG and click Trigger to run it. Stop with `docker compose stop`.

## Screenshots

| DAG | Graph view | Successful run |
|---|---|---|
| DAG 1 | ![](screenshots/dag1_graph.png) | ![](screenshots/dag1_success.png) |
| DAG 2 | ![](screenshots/dag2_graph.png) | ![](screenshots/dag2_success.png) |
| DAG 3 | ![](screenshots/dag3_graph.png) | ![](screenshots/dag3_success.png) |