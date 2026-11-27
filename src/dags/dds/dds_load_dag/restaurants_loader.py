import json
from logging import Logger

from dds.dds_settings_repository import DdsEtlSettingsRepository, EtlSetting
from lib import PgConnect
from psycopg import Connection
from psycopg.rows import class_row
from lib.dict_util import json2str
from pydantic import BaseModel
from typing import List, Any


class RestaurantObj(BaseModel):
    id: int
    object_id: str
    object_value: str


class RestaurantsStgRepository:
    def __init__(self, conn: Connection) -> None:
        self._conn = conn
        
    def list_restaurants(self, restaurants_threshold: int, limit: int) -> List[RestaurantObj]:
        with self._conn.cursor(row_factory=class_row(RestaurantObj)) as cur:
            cur.execute(
                """
                    SELECT id, object_id, object_value
                    FROM stg.ordersystem_restaurants
                    WHERE id > %(threshold)s
                    ORDER BY id ASC
                    LIMIT %(limit)s;
                """, {
                    "threshold": restaurants_threshold,
                    "limit": limit
                }
            )
            return cur.fetchall()


       
class RestaurantsDestRepository:
    
    def insert_restaurants(self, conn: Connection, id: int, object_id: str, val: Any) -> None:
        doc = json.loads(val) if isinstance(val, str) else val
        restaurant_name = doc["name"]
        active_from = doc["update_ts"]

        with conn.cursor() as cur:
            # 1) Закрываем актуальную версию, если название изменилось
            cur.execute(
                """
                UPDATE dds.dm_restaurants
                SET active_to = %(active_from)s::timestamp
                WHERE id = %(id)s
                    AND restaurant_id = %(restaurant_id)s::varchar
                    AND active_to = '2099-12-31'::timestamp
                    AND restaurant_name IS DISTINCT FROM %(restaurant_name)s::varchar;
                """,
                {
                    "id": id,
                    "restaurant_id": object_id,
                    "restaurant_name": restaurant_name,
                    "active_from": active_from,
                },
            )

            # 2) Вставляем новую версию, если актуальной с таким названием ещё нет
            cur.execute(
                """
                INSERT INTO dds.dm_restaurants
                    (id, restaurant_id, restaurant_name, active_from, active_to)
                SELECT
                    %(id)s,
                    %(restaurant_id)s::varchar,
                    %(restaurant_name)s::varchar,
                    %(active_from)s::timestamp,
                    '2099-12-31'::timestamp
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM dds.dm_restaurants
                    WHERE restaurant_id = %(restaurant_id)s::varchar
                      AND active_to = '2099-12-31'::timestamp
                      AND restaurant_name = %(restaurant_name)s::varchar
                );
                """,
                {   
                    "id": id,
                    "restaurant_id": object_id,
                    "restaurant_name": restaurant_name,
                    "active_from": active_from,
                },
            )


class RestaurantsLoader:
    WF_KEY = "restaurants_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"
    BATCH_LIMIT = 1

    def __init__(self, pg_stg: PgConnect, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.dds = RestaurantsDestRepository()
        self.settings_repository = DdsEtlSettingsRepository()
        self.log = log
        
    def load_restaurants(self):
        with self.pg_stg.client() as stg_conn, self.pg_dest.connection() as dest_conn:
            stg_conn.autocommit = True # STG читаем в autocommit: каждый SELECT - своя короткая транзакция
            stg = RestaurantsStgRepository(stg_conn)
            
            wf_setting = self.settings_repository.get_setting(dest_conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(
                    id=0,
                    workflow_key=self.WF_KEY,
                    workflow_settings={self.LAST_LOADED_ID_KEY: -1},
                )

            last_loaded = int(wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY])
            
            while True:
                load_queue = stg.list_restaurants(last_loaded, self.BATCH_LIMIT)
                self.log.info(f"Found {len(load_queue)} restaurants to load.")
                if not load_queue:
                    self.log.info("Quitting.")
                    break
            
                for restaurant in load_queue:
                    self.dds.insert_restaurants(dest_conn, int(restaurant.id), str(restaurant.object_id), restaurant.object_value)

                last_loaded = max(t.id for t in load_queue)
                wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = last_loaded
                self.settings_repository.save_setting(
                    dest_conn,
                    wf_setting.workflow_key,
                    json2str(wf_setting.workflow_settings),
                )
                dest_conn.commit() # фиксируем батч для консистентности: вставки + сдвиг прогресса

            self.log.info(f"Load finished on {last_loaded}")