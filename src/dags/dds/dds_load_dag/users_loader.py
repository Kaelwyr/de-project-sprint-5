import json
from logging import Logger

from dds.dds_settings_repository import DdsEtlSettingsRepository, EtlSetting
from lib import PgConnect
from psycopg import Connection
from psycopg.rows import class_row
from lib.dict_util import json2str
from pydantic import BaseModel
from typing import List, Any


class UserObj(BaseModel):
    id: int
    object_id: str
    object_value: str


class UsersStgRepository:
    def __init__(self, conn: Connection) -> None:
        self._conn = conn
        
    def list_users(self, users_threshold: int, limit: int) -> List[UserObj]:
        with self._conn.cursor(row_factory=class_row(UserObj)) as cur:
            cur.execute(
                """
                    SELECT id, object_id, object_value
                    FROM stg.ordersystem_users
                    WHERE id > %(threshold)s
                    ORDER BY id ASC
                    LIMIT %(limit)s;
                """, {
                    "threshold": users_threshold,
                    "limit": limit
                }
            )
            return cur.fetchall()


       
class UsersDestRepository:
    
    def insert_users(self, conn: Connection, object_id: str, val: Any) -> None:
        doc = json.loads(val) if isinstance(val, str) else val
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO dds.dm_users (user_id, user_name, user_login)
                    VALUES (%(user_id)s, %(user_name)s, %(user_login)s)
                    ON CONFLICT (user_id) DO UPDATE
                    SET
                        user_name  = EXCLUDED.user_name,
                        user_login = EXCLUDED.user_login;
                """,
                {
                    "user_id": object_id,
                    "user_name": doc["name"],
                    "user_login": doc["login"],
                },
            )


class UsersLoader:
    WF_KEY = "users_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"
    BATCH_LIMIT = 20

    def __init__(self, pg_stg: PgConnect, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.dds = UsersDestRepository()
        self.settings_repository = DdsEtlSettingsRepository()
        self.log = log
        
    def load_users(self):
        with self.pg_stg.client() as stg_conn, self.pg_dest.connection() as dest_conn:
            stg_conn.autocommit = True # STG читаем в autocommit: каждый SELECT - своя короткая транзакция
            stg = UsersStgRepository(stg_conn)
            
            wf_setting = self.settings_repository.get_setting(dest_conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(
                    id=0,
                    workflow_key=self.WF_KEY,
                    workflow_settings={self.LAST_LOADED_ID_KEY: -1},
                )

            last_loaded = int(wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY])
            
            while True:
                load_queue = stg.list_users(last_loaded, self.BATCH_LIMIT)
                self.log.info(f"Found {len(load_queue)} users to load.")
                if not load_queue:
                    self.log.info("Quitting.")
                    break
            
                for user in load_queue:
                    self.dds.insert_users(dest_conn, str(user.object_id), user.object_value)

                last_loaded = max(t.id for t in load_queue)
                wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = last_loaded
                self.settings_repository.save_setting(
                    dest_conn,
                    wf_setting.workflow_key,
                    json2str(wf_setting.workflow_settings),
                )
                dest_conn.commit() # фиксируем батч для консистентности: вставки + сдвиг прогресса

            self.log.info(f"Load finished on {last_loaded}")