import logging
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from tests.run_tests_dag.sql_test_runner import SqlTestRunner
from lib import ConnectionBuilder

log = logging.getLogger(__name__)

SQL_TESTS_PATH = str(Path(__file__).parent / "sql")


@dag(
    schedule_interval=None,  # тесты запускаются вручную
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    tags=['tests', 'sql'],
    is_paused_upon_creation=True
)
def run_tests_dag():
    # Подключение к базе dwh.
    dwh_pg_connect = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")

    @task(task_id="run_sql_tests")
    def run_sql_tests():
        runner = SqlTestRunner(dwh_pg_connect, log)
        runner.run_tests(SQL_TESTS_PATH)

    # Один таск — прогон всех тестов.
    run_sql_tests()


run_tests_dag = run_tests_dag()