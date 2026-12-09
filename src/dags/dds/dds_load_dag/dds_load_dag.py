import logging

import pendulum
from airflow.decorators import dag, task
from dds.dds_load_dag.users_loader import UsersLoader
from dds.dds_load_dag.timestamps_loader import TimestampsLoader
from dds.dds_load_dag.restaurants_loader import RestaurantsLoader
from dds.dds_load_dag.products_loader import ProductsLoader
from dds.dds_load_dag.orders_loader import OrdersLoader
from dds.dds_load_dag.couriers_loader import CouriersLoader
from dds.dds_load_dag.product_sales_loader import ProductSalesLoader
from dds.dds_load_dag.deliveries_loader import DeliveriesLoader
from lib import ConnectionBuilder

log = logging.getLogger(__name__)


@dag(
    schedule_interval='0/30 * * * *',  # Задаем расписание выполнения дага - каждые 30 минут.
    start_date=pendulum.datetime(2022, 1, 1, tz="UTC"),
    catchup=False,
    tags=['dds', 'load'],
    is_paused_upon_creation=True
)
def dds_dm_dag():
    # Создаем подключение к базе dwh.
    dwh_pg_connect = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")

    # Объявляем таски, которые загружают данные.
    @task(task_id="users_load")
    def load_dm_users():
        loader = UsersLoader(dwh_pg_connect, dwh_pg_connect, log)
        loader.load_users()
    
    @task(task_id="couriers_load")
    def load_dm_couriers():
        loader = CouriersLoader(dwh_pg_connect, dwh_pg_connect, log)
        loader.load_couriers()
    
    @task(task_id="restaurants_load")
    def load_dm_restaurants():
        loader = RestaurantsLoader(dwh_pg_connect, dwh_pg_connect, log)
        loader.load_restaurants()
        
    @task(task_id="timestamps_load")
    def load_dm_timestamps():
        loader = TimestampsLoader(dwh_pg_connect, dwh_pg_connect, log)
        loader.load_timestamps()
    
    @task(task_id="products_load")
    def load_dm_products():
        loader = ProductsLoader(dwh_pg_connect, dwh_pg_connect, log)
        loader.load_products()
        
    @task(task_id="orders_load")
    def load_dm_orders():
        loader = OrdersLoader(dwh_pg_connect, dwh_pg_connect, log)
        loader.load_orders()
        
    @task(task_id="fct_product_sales_load")
    def load_fct_product_sales():
        loader = ProductSalesLoader(dwh_pg_connect, dwh_pg_connect, log)
        loader.load_product_sales()
        
    @task(task_id="fct_deliveries_load")
    def fct_deliveries_load():
        loader = DeliveriesLoader(dwh_pg_connect, dwh_pg_connect, log)
        loader.load_deliveries()
    

    # Инициализируем объявленные таски.
    dm_users_loader = load_dm_users()
    dm_couriers_loader = load_dm_couriers()
    dm_restaurants_loader = load_dm_restaurants()
    dm_timestamps_loader = load_dm_timestamps()
    dm_products_loader = load_dm_products()
    dm_orders_loader = load_dm_orders()
    fct_product_sales_loader = load_fct_product_sales()
    fct_deliveries_loader = fct_deliveries_load()
    
    
    # Далее задаем последовательность выполнения тасков.
    [dm_users_loader, dm_couriers_loader, dm_restaurants_loader, dm_timestamps_loader] \
    >> dm_products_loader >> dm_orders_loader \
    >> [fct_product_sales_loader, fct_deliveries_loader]
    
dds_dm_dag = dds_dm_dag()