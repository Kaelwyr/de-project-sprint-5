from datetime import datetime
from logging import Logger
from typing import List

from stg import EtlSetting, StgEtlSettingsRepository
from stg.deliveries_system_dag.pg_saver import PgSaver

from lib.api_getter import api_request
from lib import PgConnect
from lib.dict_util import json2str


class DeliveriesReader:
    def __init__(self, api_client: api_request, page_size: int = 50) -> None:
        self.client = api_client
        self.page_size = page_size

    def get_deliveries(
        self, from_ts: datetime, to_ts: datetime, restaurant_id: str
    ) -> list:
        """
        Возвращает доставки конкретного ресторана, у которых дата доставки
        в [from_ts, to_ts). Остальные параметры — как в curl-примере:
            restaurant_id, from, to, sort_field, sort_direction, limit, offset
        """
        all_items = []
        offset = 0
        while True:
            batch = self.client.get_data(
                "deliveries",
                **{
                    "restaurant_id":  restaurant_id,
                    "from":           from_ts.strftime("%Y-%m-%d %H:%M:%S"),
                    "to":             to_ts.strftime("%Y-%m-%d %H:%M:%S"),
                    "sort_field":     "_id",
                    "sort_direction": "asc",
                    "limit":          self.page_size,
                    "offset":         offset,
                },
            )
            items = batch.get("deliveries", []) if isinstance(batch, dict) else batch
            if not items:
                break
            all_items.extend(items)
            if len(items) < self.page_size:
                break
            offset += self.page_size
        return all_items


class DeliveriesLoader:
    _LOG_THRESHOLD = 100

    WF_KEY = "deliveriessystem_deliveries_origin_to_stg_workflow"
    LAST_LOADED_TS_KEY = "last_loaded_ts"

    def __init__(
        self,
        collection_loader: DeliveriesReader,
        pg_dest: PgConnect,
        pg_saver: PgSaver,
        logger: Logger,
    ) -> None:
        self.collection_loader = collection_loader
        self.pg_saver = pg_saver
        self.pg_dest = pg_dest
        self.settings_repository = StgEtlSettingsRepository()
        self.log = logger

    def _list_restaurant_ids(self, conn) -> List[str]:
        """
        object_id — бизнес-ключ ресторана из API (id).
        """
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT DISTINCT object_id
                    FROM stg.deliveriessystem_restaurants
                    ORDER BY object_id
                """
            )
            return [row[0] for row in cur.fetchall() if row[0]]

    def run_copy(self) -> int:
        with self.pg_dest.connection() as conn:
            wf_setting = self.settings_repository.get_setting(conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(
                    id=0,
                    workflow_key=self.WF_KEY,
                    workflow_settings={
                        self.LAST_LOADED_TS_KEY: datetime(2022, 1, 1).isoformat()
                    },
                )

            last_loaded_ts = datetime.fromisoformat(
                wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY]
            )
            to_ts = datetime.now()

            restaurant_ids = self._list_restaurant_ids(conn)
            if not restaurant_ids:
                self.log.warning(
                    "No restaurants in dds.dm_restaurants. "
                    "Run dds restaurants_load first. Quitting."
                )
                return 0

            self.log.info(
                "starting load for %d restaurants. window: [%s, %s)",
                len(restaurant_ids), last_loaded_ts, to_ts,
            )

            total_saved = 0
            for restaurant_id in restaurant_ids:
                load_queue = self.collection_loader.get_deliveries(
                    last_loaded_ts, to_ts, restaurant_id
                )
                if not load_queue:
                    self.log.info(
                        "restaurant %s: no deliveries in window", restaurant_id
                    )
                    continue

                self.log.info(
                    "restaurant %s: %d deliveries to sync",
                    restaurant_id, len(load_queue),
                )
                for d in load_queue:
                    self.pg_saver.save_deliveries(
                        conn,
                        str(d["delivery_id"]),
                        restaurant_id,
                        datetime.now(),
                        d,
                    )
                    total_saved += 1
                    if total_saved % self._LOG_THRESHOLD == 0:
                        self.log.info(
                            "processed %d deliveries total "
                            "(last restaurant=%s)",
                            total_saved, restaurant_id,
                        )

            # Чекпоинт — ОДИН раз после прохода по всем ресторанам.
            wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY] = to_ts.isoformat()
            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting(
                conn, wf_setting.workflow_key, wf_setting_json
            )
            self.log.info(
                "Finishing. Total saved: %d. Last checkpoint: %s",
                total_saved, wf_setting_json,
            )
            return total_saved