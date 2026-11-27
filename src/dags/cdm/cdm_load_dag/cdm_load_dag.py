import logging

import pendulum
from airflow.decorators import dag, task
from cdm.cdm_load_dag.settlement_report_loader import SettlementReportLoader
from lib import ConnectionBuilder

log = logging.getLogger(__name__)


@dag(
    schedule_interval='0/15 * * * *',  # Задаем расписание выполнения дага - каждый 15 минут.
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"), 
    catchup=False,
    tags=['cdm', 'load'],
    is_paused_upon_creation=True
)
def cdm_dm_dag():
    # Создаем подключение к базе dwh.
    dwh_pg_connect = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")

    # Объявляем таски
    @task(task_id="settlement_report_load")
    def load_dm_settlement_report():
        loader = SettlementReportLoader(dwh_pg_connect, dwh_pg_connect, log)
        loader.load_settlement_report()

    # Инициализируем объявленные таски
    dm_settlement_report = load_dm_settlement_report()
    
    # Далее задаем последовательность выполнения тасков
    dm_settlement_report
    
cdm_dm_dag = cdm_dm_dag()
