from datetime import datetime
from typing import Any

from lib.dict_util import json2str
from psycopg import Connection


class PgSaver:

    def save_restaurants(self, conn: Connection, id: str, update_ts: datetime, val: Any):
        str_val = json2str(val)
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO stg.deliveriessystem_restaurants(object_id, object_value, update_ts)
                    VALUES (%(id)s, %(val)s, %(update_ts)s)
                    ON CONFLICT (object_id) DO UPDATE
                    SET
                        object_value = EXCLUDED.object_value,
                        update_ts = EXCLUDED.update_ts;
                """,
                {
                    "id": id,
                    "val": str_val,
                    "update_ts": update_ts
                }
            )
            
    def save_couriers(self, conn: Connection, id: str, update_ts: datetime, val: Any):
            str_val = json2str(val)
            with conn.cursor() as cur:
                cur.execute(
                    """
                        INSERT INTO stg.deliveriessystem_couriers(object_id, object_value, update_ts)
                        VALUES (%(id)s, %(val)s, %(update_ts)s)
                        ON CONFLICT (object_id) DO UPDATE
                        SET
                            object_value = EXCLUDED.object_value,
                            update_ts = EXCLUDED.update_ts;
                    """,
                    {
                        "id": id,
                        "val": str_val,
                        "update_ts": update_ts
                    }
                )
    
    
    def save_deliveries(self, conn: Connection, id: str, restaurant_id: str, update_ts: datetime, val: Any,):
        str_val = json2str(val)
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO stg.deliveriessystem_deliveries(
                        object_id, restaurant_id, object_value, update_ts
                    )
                    VALUES (%(id)s, %(restaurant_id)s, %(val)s, %(update_ts)s)
                    ON CONFLICT (restaurant_id, object_id) DO UPDATE
                    SET
                        object_value = EXCLUDED.object_value,
                        update_ts    = EXCLUDED.update_ts;
                """,
                {
                    "id":            id,
                    "restaurant_id": restaurant_id,
                    "val":           str_val,
                    "update_ts":     update_ts,
                },
            )