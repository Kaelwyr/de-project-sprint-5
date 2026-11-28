import json
from logging import Logger

from dds.dds_settings_repository import DdsEtlSettingsRepository, EtlSetting
from lib import PgConnect
from psycopg import Connection
from psycopg.rows import class_row
from lib.dict_util import json2str
from pydantic import BaseModel
from typing import List, Any


class СourierObj(BaseModel):
    id: int
    object_id: str
    object_value: str


class СouriersStgRepository:
    def __init__(self, conn: Connection) -> None:
        self._conn = conn
        
    def list_couriers(self, couriers_threshold: int, limit: int) -> List[СourierObj]:
        with self._conn.cursor(row_factory=class_row(СourierObj)) as cur:
            cur.execute(
                """
                    SELECT id, object_id, object_value
                    FROM stg.deliveriessystem_couriers
                    WHERE id > %(threshold)s
                    ORDER BY id ASC
                    LIMIT %(limit)s;
                """, {
                    "threshold": couriers_threshold,
                    "limit": limit
                }
            )
            return cur.fetchall()


class СouriersDestRepository:
    
    def insert_couriers(self, conn: Connection, object_id: str, val: Any) -> None:
        doc = json.loads(val) if isinstance(val, str) else val
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO dds.dm_couriers (courier_id, courier_name)
                    VALUES (%(courier_id)s, %(courier_name)s)
                    ON CONFLICT (courier_id) DO UPDATE
                    SET courier_name  = EXCLUDED.courier_name;
                """,
                {
                    "courier_id": object_id,
                    "courier_name": doc["name"]
                },
            )


class CouriersLoader:
    WF_KEY = "couriers_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"
    BATCH_LIMIT = 20

    def __init__(self, pg_stg: PgConnect, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.dds = СouriersDestRepository()
        self.settings_repository = DdsEtlSettingsRepository()
        self.log = log
        
    def load_couriers(self):
        with self.pg_stg.client() as stg_conn, self.pg_dest.connection() as dest_conn:
            stg_conn.autocommit = True
            stg = СouriersStgRepository(stg_conn)
            
            wf_setting = self.settings_repository.get_setting(dest_conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(
                    id=0,
                    workflow_key=self.WF_KEY,
                    workflow_settings={self.LAST_LOADED_ID_KEY: -1},
                )

            last_loaded = int(wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY])
            
            while True:
                load_queue = stg.list_couriers(last_loaded, self.BATCH_LIMIT)
                self.log.info(f"Found {len(load_queue)} couriers to load.")
                if not load_queue:
                    self.log.info("Quitting.")
                    break
            
                for courier in load_queue:
                    self.dds.insert_couriers(dest_conn, str(courier.object_id), courier.object_value)

                last_loaded = max(t.id for t in load_queue)
                wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = last_loaded
                self.settings_repository.save_setting(
                    dest_conn,
                    wf_setting.workflow_key,
                    json2str(wf_setting.workflow_settings),
                )
                dest_conn.commit()

            self.log.info(f"Load finished on {last_loaded}")