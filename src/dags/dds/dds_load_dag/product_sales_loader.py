import json
from logging import Logger
from dds.dds_settings_repository import DdsEtlSettingsRepository, EtlSetting
from lib import PgConnect
from psycopg import Connection
from psycopg.rows import class_row
from lib.dict_util import json2str
from pydantic import BaseModel
from typing import List
from decimal import Decimal


class ProductSalesObj(BaseModel):
    product_id: int          # surrogate key из dds.dm_products.id
    order_id: int            # surrogate key из dds.dm_orders.id
    count: int               # кол-во из order_items
    price: Decimal           # цена за единицу
    total_sum: Decimal       # count * price
    bonus_payment: Decimal   # 0, если бонусной транзакции нет
    bonus_grant: Decimal     # 0, если бонусной транзакции нет


class ProductSalesStgRepository:
    def __init__(self, conn: Connection) -> None:
        self._conn = conn

    def list_product_sales(self, product_sales_threshold: int, limit: int) -> List[ProductSalesObj]:
        with self._conn.cursor(row_factory=class_row(ProductSalesObj)) as cur:
            cur.execute(
                """
                    WITH batch AS (
                        SELECT o.id AS order_id
                        FROM dds.dm_orders AS o
                        WHERE o.id > %(threshold)s
                        ORDER BY o.id
                        LIMIT %(limit)s
                    ),
                    first_stg AS (
                        SELECT DISTINCT ON (object_id)
                            object_id,
                            object_value::jsonb AS object_value
                        FROM stg.ordersystem_orders
                        WHERE object_value::jsonb ->> 'final_status'
                              IN ('CLOSED', 'CANCELLED')
                        ORDER BY object_id, id ASC
                    ),
                    cte1 AS (
                        SELECT
                            o.id                                AS order_id,
                            o.order_key                         AS order_key,
                            dp.id                               AS product_id,
                            dp.product_id                       AS product_src_id,
                            (item ->> 'price')::numeric(14,2)   AS price,
                            (item ->> 'quantity')::int          AS count
                        FROM batch AS b
                        JOIN dds.dm_orders AS o ON o.id = b.order_id
                        JOIN first_stg     AS ls ON ls.object_id = o.order_key
                        CROSS JOIN LATERAL
                            jsonb_array_elements(ls.object_value -> 'order_items') AS item
                        JOIN dds.dm_products AS dp
                          ON dp.product_id = item ->> 'id'
                         AND dp.active_to = '2099-12-31'::timestamp
                    ),
                    cte2 AS (
                        SELECT DISTINCT ON (
                                   event_value::jsonb ->> 'order_id',
                                   pay ->> 'product_id'
                               )
                            event_value::jsonb ->> 'order_id' AS order_key,
                            pay ->> 'product_id'              AS product_src_id,
                            (pay ->> 'bonus_payment')::numeric(14,2) AS bonus_payment,
                            (pay ->> 'bonus_grant')::numeric(14,2)   AS bonus_grant
                        FROM stg.bonussystem_events AS be
                        CROSS JOIN LATERAL
                            jsonb_array_elements(
                                be.event_value::jsonb -> 'product_payments'
                            ) AS pay
                        WHERE be.event_type = 'bonus_transaction'
                        ORDER BY event_value::jsonb ->> 'order_id',
                                 pay ->> 'product_id',
                                 be.id DESC
                    )
                    SELECT
                        c1.product_id,
                        c1.order_id,
                        c1.count,
                        c1.price,
                        (c1.price * c1.count)::numeric(14,2) AS total_sum,
                        c2.bonus_payment,
                        c2.bonus_grant
                    FROM cte1 AS c1
                    INNER JOIN cte2 AS c2
                        ON c2.order_key      = c1.order_key
                       AND c2.product_src_id = c1.product_src_id
                    ORDER BY c1.order_id, c1.product_id;
                """,
                {"threshold": product_sales_threshold, "limit": limit},
            )
            return cur.fetchall()


       
class ProductSalesDestRepository:

    def insert_product_sales(
        self, conn: Connection, sales: List[ProductSalesObj]
    ) -> None:
        if not sales:
            return

        # дедуп по (product_id, order_id)
        deduped: dict[tuple[int, int], ProductSalesObj] = {}
        for s in sales:
            deduped[(s.product_id, s.order_id)] = s
        rows = list(deduped.values())

        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO dds.fct_product_sales
                        (product_id, order_id, "count", price, total_sum,
                         bonus_payment, bonus_grant)
                    SELECT
                        u.product_id, u.order_id, u."count", u.price, u.total_sum,
                        u.bonus_payment, u.bonus_grant
                    FROM unnest(
                        %(product_ids)s::int[],
                        %(order_ids)s::int[],
                        %(counts)s::int[],
                        %(prices)s::numeric[],
                        %(total_sums)s::numeric[],
                        %(bonus_payments)s::numeric[],
                        %(bonus_grants)s::numeric[]
                    ) AS u(product_id, order_id, "count", price, total_sum,
                           bonus_payment, bonus_grant)
                    ON CONFLICT (order_id, product_id) DO UPDATE
                    SET
                        "count"       = EXCLUDED."count",
                        price         = EXCLUDED.price,
                        total_sum     = EXCLUDED.total_sum,
                        bonus_payment = EXCLUDED.bonus_payment,
                        bonus_grant   = EXCLUDED.bonus_grant;
                """,
                {
                    "product_ids":    [s.product_id    for s in rows],
                    "order_ids":      [s.order_id      for s in rows],
                    "counts":         [s.count         for s in rows],
                    "prices":         [s.price         for s in rows],
                    "total_sums":     [s.total_sum     for s in rows],
                    "bonus_payments": [s.bonus_payment for s in rows],
                    "bonus_grants":   [s.bonus_grant   for s in rows],
                },
            )


class ProductSalesLoader:
    WF_KEY = "product_sales_dds_workflow"
    LAST_LOADED_ORDER_ID_KEY = "last_loaded_order_id"
    BATCH_LIMIT = 100

    def __init__(self, pg_stg: PgConnect, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_stg = pg_stg
        self.pg_dest = pg_dest
        self.dds = ProductSalesDestRepository()
        self.settings_repository = DdsEtlSettingsRepository()
        self.log = log

    def _batch_max_order_id(self, conn: Connection, last_loaded: int):
        """
        Возвращает max(dm_orders.id) в текущем батче (id > last_loaded LIMIT BATCH_LIMIT).
        None — если заказов больше нет.
        """
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT MAX(id)
                    FROM (
                        SELECT id FROM dds.dm_orders
                        WHERE id > %(threshold)s
                        ORDER BY id
                        LIMIT %(limit)s
                    ) x
                """,
                {"threshold": last_loaded, "limit": self.BATCH_LIMIT},
            )
            return cur.fetchone()[0]

    def load_product_sales(self):
        with self.pg_dest.connection() as dest_conn:
            stg = ProductSalesStgRepository(dest_conn)

            wf_setting = self.settings_repository.get_setting(dest_conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(
                    id=0,
                    workflow_key=self.WF_KEY,
                    workflow_settings={},
                )

            last_loaded = int(
                wf_setting.workflow_settings.get(self.LAST_LOADED_ORDER_ID_KEY, -1)
            )

            while True:
                batch_max = self._batch_max_order_id(dest_conn, last_loaded)

                if batch_max is None:
                    self.log.info(f"No more orders after id={last_loaded}. Quitting.")
                    break

                load_queue: List[ProductSalesObj] = stg.list_product_sales(
                    last_loaded, self.BATCH_LIMIT
                )
                self.log.info(
                    f"Batch ({last_loaded}, {batch_max}]: "
                    f"found {len(load_queue)} product_sales rows."
                )

                if load_queue:
                    self.dds.insert_product_sales(dest_conn, load_queue)

                last_loaded = batch_max
                wf_setting.workflow_settings[self.LAST_LOADED_ORDER_ID_KEY] = last_loaded
                self.settings_repository.save_setting(
                    dest_conn,
                    wf_setting.workflow_key,
                    json2str(wf_setting.workflow_settings),
                )
                dest_conn.commit()

            self.log.info(f"Load finished on order_id={last_loaded}")