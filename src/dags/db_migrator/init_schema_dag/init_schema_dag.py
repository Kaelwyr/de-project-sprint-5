import logging

import pendulum
from airflow.decorators import dag, task
from airflow.models.variable import Variable
from db_migrator.init_schema_dag.schema_init import SchemaDdl
from lib import ConnectionBuilder

log = logging.getLogger(__name__)


@dag(
    schedule_interval='0/15 * * * *',  # Задаем расписание выполнения дага - каждый 15 минут.
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"), 
    catchup=False,
    tags=['schema', 'ddl'],
    is_paused_upon_creation=True  
)
def db_migrator_init_schema():
    # Создаем подключение к базе dwh.
    dwh_pg_connect = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")

    # Забираем путь до каталога с SQL-файлами из переменных Airflow.
    ddl_path = Variable.get("DB_MIGRATOR_DDL_FILES_PATH")

    # Объявляем таск, который создает структуру таблиц.
    @task(task_id="schema_init")
    def schema_init():
        rest_loader = SchemaDdl(dwh_pg_connect, log)
        rest_loader.init_schema(ddl_path)


    init_schema = schema_init()

    # Задаем последовательность выполнения тасков. У нас только инициализация схемы.
    init_schema


# Вызываем функцию, описывающую даг.
db_migrator_init_schema = db_migrator_init_schema()
