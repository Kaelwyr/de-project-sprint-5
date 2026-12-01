from datetime import datetime
from logging import Logger

from stg.deliveries_system_dag.pg_saver import PgSaver
from lib import PgConnect, EtlSettingsRepository, EtlSetting, api_request
from lib.dict_util import json2str


class RestaurantsReader:
    def __init__(self, api_client: api_request, page_size: int = 50) -> None:
        self.client = api_client
        self.page_size = page_size

    def get_restaurants(self) -> list:
        """Возвращает всех ресторанов, итерируясь по страницам /restaurants."""
        all_items = []
        offset = 0
        while True:
            batch = self.client.get_data(
                "restaurants",
                sort_field="_id",
                sort_direction="asc",
                limit=self.page_size,
                offset=offset,
            )
            items = batch.get("restaurants", []) if isinstance(batch, dict) else batch
            if not items:
                break
            all_items.extend(items)
            if len(items) < self.page_size:
                break
            offset += self.page_size
        return all_items


class RestaurantsLoader:
    _LOG_THRESHOLD = 2

    WF_KEY = "deliveriessystem_restaurants_origin_to_stg_workflow"
    LAST_LOADED_TS_KEY = "last_loaded_ts"
    
    SCHEMA = 'stg'

    def __init__(
        self,
        collection_loader: RestaurantsReader,
        pg_dest: PgConnect,
        pg_saver: PgSaver,
        logger: Logger,
    ) -> None:
        self.collection_loader = collection_loader
        self.pg_saver = pg_saver
        self.pg_dest = pg_dest
        self.settings_repository = EtlSettingsRepository()
        self.log = logger

    def run_copy(self) -> int:
        with self.pg_dest.connection() as conn:
            wf_setting = self.settings_repository.get_setting(conn, self.WF_KEY, self.SCHEMA)
            if not wf_setting:
                wf_setting = EtlSetting(
                    id=0,
                    workflow_key=self.WF_KEY,
                    workflow_settings={
                        self.LAST_LOADED_TS_KEY: datetime(2022, 1, 1).isoformat()
                    },
                )

            self.log.info(
                "starting load. previous checkpoint: %s",
                wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY],
            )

            load_queue = self.collection_loader.get_restaurants()
            self.log.info("Found %d restaurants to sync.", len(load_queue))
            if not load_queue:
                self.log.info("Quitting.")
                return 0

            i = 0
            for d in load_queue:
                # API не отдаёт update_ts — указываем момент загрузки.
                self.pg_saver.save_restaurants(conn, str(d["_id"]), datetime.now(), d)
                i += 1
                if i % self._LOG_THRESHOLD == 0:
                    self.log.info("processed %d of %d restaurants", i, len(load_queue))

            wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY] = datetime.now().isoformat()
            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting(conn, wf_setting.workflow_key, wf_setting_json, self.SCHEMA)

            self.log.info("Finishing. Last checkpoint: %s", wf_setting_json)
            return len(load_queue)