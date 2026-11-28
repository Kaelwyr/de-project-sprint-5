import logging

import pendulum
from airflow.decorators import dag, task
from airflow.models.variable import Variable
from stg.deliveries_system_dag.pg_saver import PgSaver
from stg.deliveries_system_dag.couriers_loader import CouriersReader, CouriersLoader
from stg.deliveries_system_dag.restaurants_loader import RestaurantsReader, RestaurantsLoader
from stg.deliveries_system_dag.deliveries_loader import DeliveriesReader, DeliveriesLoader
from lib import ConnectionBuilder
from lib.api_getter import api_request

log = logging.getLogger(__name__)


@dag(
    schedule_interval='0/15 * * * *',
    start_date=pendulum.datetime(2022, 1, 1, tz="UTC"),
    catchup=False,
    tags=['stg', 'origin'],
    is_paused_upon_creation=True,
)

def stg_deliveries_system():
    dwh_pg_connect = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")
    
    def _make_client() -> api_request:
        return api_request(
            base_url=Variable.get("DELIVERIES_SYSTEM_API_URL"),
            nickname=Variable.get("DELIVERIES_SYSTEM_API_NICKNAME"),
            cohort=Variable.get("DELIVERIES_SYSTEM_API_COHORT"),
            api_key=Variable.get("DELIVERIES_SYSTEM_API_KEY"),
        )

    @task()
    def load_couriers():
        with _make_client() as client:
            reader = CouriersReader(client)
            loader = CouriersLoader(reader, dwh_pg_connect, PgSaver(), log)
            return loader.run_copy()

    @task()
    def load_restaurants():
        with _make_client() as client:
            reader = RestaurantsReader(client)
            loader = RestaurantsLoader(reader, dwh_pg_connect, PgSaver(), log)
            return loader.run_copy()

    @task()
    def load_deliveries():
        with _make_client() as client:
            reader = DeliveriesReader(client)
            loader = DeliveriesLoader(reader, dwh_pg_connect, PgSaver(), log)
            return loader.run_copy()


    couriers_load = load_couriers()
    restaurants_loader = load_restaurants()
    deliveries_load = load_deliveries()
    

    couriers_load >> restaurants_loader >> deliveries_load


deliveries_stg_dag = stg_deliveries_system()