from datetime import datetime
from logging import Logger

from stg import EtlSetting, StgEtlSettingsRepository
from stg.deliveries_system_dag.pg_saver import PgSaver

from lib.api_getter import api_request
from lib import PgConnect
from lib.dict_util import json2str


class DeliveriesReader:
    def __init__(self, api_client: api_request, page_size: int = 50) -> None:
        self.client = api_client
        self.page_size = page_size

    def get_deliveries(self, from_ts: datetime, to_ts: datetime) -> list:
        """Возвращает доставки, у которых дата доставки в [from_ts, to_ts)."""
        all_items = []
        offset = 0
        while True:
            batch = self.client.get_data(
                "deliveries",
                **{
                    "from": from_ts.strftime("%Y-%m-%d %H:%M:%S"),
                    "to":   to_ts.strftime("%Y-%m-%d %H:%M:%S"),
                    "sort_field": "_id",
                    "sort_direction": "asc",
                    "limit": self.page_size,
                    "offset": offset,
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
    _LOG_THRESHOLD = 2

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
            self.log.info(
                "starting load. window: [%s, %s)", last_loaded_ts, to_ts
            )

            load_queue = self.collection_loader.get_deliveries(last_loaded_ts, to_ts)
            self.log.info("Found %d deliveries to sync.", len(load_queue))
            if not load_queue:
                self.log.info("Quitting.")
                wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY] = to_ts.isoformat()
                self.settings_repository.save_setting(
                    conn, wf_setting.workflow_key, json2str(wf_setting.workflow_settings)
                )
                return 0

            i = 0
            for d in load_queue:
                self.pg_saver.save_deliveries(conn, str(d["delivery_id"]), datetime.now(), d)
                i += 1
                if i % self._LOG_THRESHOLD == 0:
                    self.log.info("processed %d of %d deliveries", i, len(load_queue))

            wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY] = to_ts.isoformat()
            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting(conn, wf_setting.workflow_key, wf_setting_json)
            self.log.info("Finishing. Last checkpoint: %s", wf_setting_json)
            return len(load_queue)