"""
### Hello Airflow (your first DAG)
Three tasks, two styles:
* `say_hello` – classic operator (BashOperator)
* `get_name` / `greet` – TaskFlow API (`@task`), with the return value passed
through XCom automatically
Dependencies: say_hello >> get_name >> greet
"""
from __future__ import annotations
from datetime import datetime
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task


@dag(
    dag_id="hello_airflow",
    schedule=None,  # only runs when you press "Trigger"
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["beginner"],
    doc_md=__doc__,
)
def hello_airflow():
    say_hello = BashOperator(
        task_id="say_hello",
        bash_command='echo "Hello from $(hostname) at $(date)"',
    )

    @task
    def get_name() -> str:
        return "Data Engineer"  # stored in XCom

    @task
    def greet(name: str) -> None:
        print(f"Assalam o Alaikum, {name}! Your first DAG works.")

    name = get_name()
    say_hello >> name
    greet(name)


hello_airflow()
    
 