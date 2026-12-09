import logging

import pendulum
from airflow.decorators import dag, task
from airflow.models import Variable
from tests.courier_ledger_test.courier_ledger_test import init_test_schema, seed_test_data, fill_actual, check_actual_vs_expected

from lib import ConnectionBuilder

log = logging.getLogger(__name__)

pg = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")
prod_sql_parent = Variable.get("courier_ledger_sql_path")

@dag(
    dag_id="courier_ledger_test_dag",
    schedule_interval=None,
    start_date=pendulum.datetime(2022, 1, 1, tz="UTC"),
    catchup=False,
    tags=["cdm", "test", "courier_ledger"],
    is_paused_upon_creation=False,
    doc_md=__doc__,
)
def courier_ledger_test_dag():
    
    @task(task_id="init_test_schema")
    def init_test_schema_task():
        init_schema = init_test_schema(pg, log)

    @task(task_id="seed_test_data")
    def seed_test_data_task():
        seed_data = seed_test_data(pg, log)
        
    @task(task_id="seed_test_data")
    def fill_actual_task():
        fill_actual_ledger = fill_actual(pg, log)

    @task(task_id="courier_ledger_test")
    def courier_ledger_test():
        passed = check_actual_vs_expected(pg, log)
        if not passed:
            raise ValueError(
                "courier_ledger_test FAILED. "
                "Смотрите public_test.dm_courier_ledger_actual vs _expected."
            )
        log.info("courier_ledger_test PASSED")

    init_test_schema_task() >> seed_test_data_task()  >> fill_actual_task() >> courier_ledger_test()


courier_ledger_test_dag = courier_ledger_test_dag()