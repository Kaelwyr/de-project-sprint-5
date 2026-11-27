
from logging import Logger

from dds.dds_settings_repository import DdsEtlSettingsRepository, EtlSetting
from lib import PgConnect
from psycopg import Connection
from psycopg.rows import class_row
from lib.dict_util import json2str
from pydantic import BaseModel
from typing import List
from datetime import datetime
import json



class ProductObj(BaseModel):
    id: int
    object_id: str
    object_value: str
    update_ts: datetime


class ProductsStgRepository:
    def __init__(self, conn: Connection) -> None:
        self._conn = conn
        
    def list_products(self, Products_threshold: int, limit: int) -> List[ProductObj]:
        with self._conn.cursor(row_factory=class_row(ProductObj)) as cur:
            cur.execute(
                """
                    SELECT s.id, s.object_id, s.object_value, s.update_ts
                    FROM stg.ordersystem_restaurants AS s
                    WHERE s.id > %(threshold)s
                    ORDER BY s.id ASC
                    LIMIT %(limit)s
                """, {
                    "threshold": Products_threshold,
                    "limit": limit
                }
            )
            return cur.fetchall()


       
class ProductsDestRepository:
    
    def insert_products(self, conn: Connection, products: List[ProductObj]) -> None:
        with conn.cursor() as cur:
            for stg in products:
                doc = (
                    json.loads(stg.object_value)
                    if isinstance(stg.object_value, str)
                    else stg.object_value
                )

                cur.execute(
                    "SELECT id FROM dds.dm_restaurants WHERE restaurant_id = %(src)s",
                    {"src": stg.object_id},
                )
                row = cur.fetchone()
                if row is None:
                    continue
                restaurant_id = row[0]
                active_from = stg.update_ts
                current_ids: list[str] = []

                for item in doc.get("menu", []):
                    product_id = item["_id"]
                    product_name = item["name"]
                    product_price = item["price"]
                    current_ids.append(product_id)
                    
                    # Закрыть текущую версию, если данные изменились
                    cur.execute(
                        """
                            UPDATE dds.dm_products
                            SET active_to = %(active_from)s
                            WHERE product_id = %(product_id)s::varchar
                              AND restaurant_id = %(restaurant_id)s
                              AND active_to = '2099-12-31'::timestamp
                              AND (product_name IS DISTINCT FROM %(product_name)s::varchar
                                   OR product_price IS DISTINCT FROM %(product_price)s::numeric(14,2)
                                )
                        """,
                        {
                            "active_from": active_from,
                            "product_id": product_id,
                            "restaurant_id": restaurant_id,
                            "product_name": product_name,
                            "product_price": product_price,
                        },
                    )

                    # Вставить новую версию, если актуальной с такими данными нет
                    cur.execute(
                        """
                            INSERT INTO dds.dm_products
                                (product_id, product_name, product_price,
                                 active_from, active_to, restaurant_id)
                            SELECT %(product_id)s::varchar
                                    , %(product_name)s::varchar
                                    , %(product_price)s::numeric(14,2)
                                    , %(active_from)s
                                    , '2099-12-31'::timestamp
                                    , %(restaurant_id)s
                            WHERE NOT EXISTS (
                                SELECT 1
                                FROM dds.dm_products
                                WHERE product_id = %(product_id)s::varchar
                                  AND restaurant_id = %(restaurant_id)s
                                  AND active_to = '2099-12-31'::timestamp
                                  AND product_name IS NOT DISTINCT FROM %(product_name)s::varchar
                                  AND product_price IS NOT DISTINCT FROM %(product_price)s::numeric(14,2)
                            )
                        """,
                        {
                            "product_id": product_id,
                            "product_name": product_name,
                            "product_price": product_price,
                            "active_from": active_from,
                            "restaurant_id": restaurant_id,
                        },
                    )
                    
                    # Закрыть позиции, которых больше нет в меню (удалены)
                    cur.execute(
                        """
                            UPDATE dds.dm_products
                            SET active_to = %(active_from)s
                            WHERE restaurant_id = %(restaurant_id)s
                            AND active_to = '2099-12-31'::timestamp
                            AND NOT (product_id = ANY(%(current_ids)s))
                        """,
                        {
                            "active_from": active_from,
                            "restaurant_id": restaurant_id,
                            "current_ids": current_ids,
                        },
                    )


class ProductsLoader:
    WF_KEY = "products_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"
    BATCH_LIMIT = 1

    def __init__(self, pg_stg: PgConnect, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.dds = ProductsDestRepository()
        self.settings_repository = DdsEtlSettingsRepository()
        self.log = log
        
    def load_products(self):
        with self.pg_stg.client() as stg_conn, self.pg_dest.connection() as dest_conn:
            stg_conn.autocommit = True # STG читаем в autocommit: каждый SELECT - своя короткая транзакция
            stg = ProductsStgRepository(stg_conn)
            
            wf_setting = self.settings_repository.get_setting(dest_conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(
                    id=0,
                    workflow_key=self.WF_KEY,
                    workflow_settings={self.LAST_LOADED_ID_KEY: -1},
                )

            last_loaded = int(wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY])
            
            while True:
                load_queue = stg.list_products(last_loaded, self.BATCH_LIMIT)
                self.log.info(f"Found {len(load_queue)} products to load.")
                if not load_queue:
                    self.log.info("Quitting.")
                    break
            
                self.dds.insert_products(dest_conn, load_queue)

                last_loaded = max(t.id for t in load_queue)
                wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = last_loaded
                self.settings_repository.save_setting(
                    dest_conn,
                    wf_setting.workflow_key,
                    json2str(wf_setting.workflow_settings),
                )
                dest_conn.commit() # фиксируем батч для консистентности: вставки + сдвиг прогресса

            self.log.info(f"Load finished on {last_loaded}")