from typing import Dict, Optional

from psycopg import Connection
from psycopg.rows import class_row
from pydantic import BaseModel


class EtlSetting(BaseModel):
    id: int
    workflow_key: str
    workflow_settings: Dict

    
class EtlSettingsRepository:    
    def get_setting(self, conn: Connection, etl_key: str, schema: str) -> Optional[EtlSetting]:
        sql = f"""
                SELECT
                    id,
                    workflow_key,
                    workflow_settings
                FROM {schema}.srv_wf_settings
                WHERE workflow_key = %(etl_key)s;
            """
        with conn.cursor(row_factory=class_row(EtlSetting)) as cur:
            
            
            cur.execute(sql, {"etl_key": etl_key},
            )
            obj = cur.fetchone()

        return obj

    def save_setting(self, conn: Connection, workflow_key: str, workflow_settings: str, schema: str) -> None:
        sql = f"""
                INSERT INTO {schema}.srv_wf_settings(workflow_key, workflow_settings)
                VALUES (%(etl_key)s, %(etl_setting)s)
                ON CONFLICT (workflow_key) DO UPDATE
                SET workflow_settings = EXCLUDED.workflow_settings;
            """
        params = {"etl_key": workflow_key, "etl_setting": workflow_settings}
        with conn.cursor() as cur:
            cur.execute(sql, params)
