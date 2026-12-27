"""Fails if any DAG file has an import error, or a task has no retries."""
from airflow.dag_processing.dagbag import DagBag
def test_dags_load_and_have_retries():
bag = DagBag(dag_folder="/opt/airflow/dags")
assert bag.import_errors == {}, bag.import_errors
for t in bag.dags["weather_etl"].tasks:
assert t.retries >= 1, f"{t.task_id} has no retries"