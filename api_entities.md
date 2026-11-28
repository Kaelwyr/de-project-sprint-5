# Проектирование DWH для подключения `deliveries_system`

## 1. Поля витрины `cdm.dm_courier_ledger`

| Поле витрины | Назначение | Источник / расчёт |
|---|---|---|
| `courier_id` | Идентификатор курьера (бизнес-ключ) | `dds.dm_couriers.courier_id` |
| `courier_name` | Имя курьера | `dds.dm_couriers.courier_name` |
| `settlement_year` | Год расчёта | `dds.dm_timestamps.year` через `dds.fct_deliveries.order_ts_id` |
| `settlement_month` | Месяц расчёта | `dds.dm_timestamps.month` через `dds.fct_deliveries.order_ts_id` |
| `orders_count` | Кол-во заказов курьера за месяц | `COUNT(*)` по `dds.fct_deliveries` в разрезе `(courier_id, year, month)` |
| `orders_total_sum` | Общая сумма заказов | `SUM(dds.fct_product_sales.total_sum)` по `order_id` |
| `rate_avg` | Средний рейтинг курьера | `AVG(dds.fct_deliveries.rate) FILTER (WHERE rate IS NOT NULL)` |
| `order_processing_fee` | Комиссия обработки | `orders_total_sum * 0.25` |
| `courier_order_sum` | Сумма выплат курьеру за заказы | Расчёт по бакетам `rate_avg` × `orders_total_sum` с минимальной выплатой за заказ |
| `courier_tips_sum` | Сумма чаевых | `SUM(dds.fct_deliveries.tip_sum)` |
| `courier_reward_sum` | Итоговое вознаграждение | `courier_order_sum + courier_tips_sum * 0.95` |



- `settlement_year` / `settlement_month` считаются по **дате оформления заказа**, а не доставки. Заказ, оформленный `31.01 23:55` и доставленный `01.02 00:15`, попадает в **январский** отчёт. Поэтому витрина использует `fct_deliveries.order_ts_id`, а `delivery_ts_id` хранится в факте отдельно — для оперативной аналитики (SLA, время в пути), не для начислений.

- Если у курьера за месяц **все** `rate = NULL` — строка в `cdm.dm_courier_ledger` **не создаётся** (`HAVING count(rate) > 0`). Курьер ещё не рассчитан, а не получает `rate_avg = 0` (худший бакет выплат). `NULL` в отдельных `rate` средний не занижает — `avg()` в SQL игнорирует NULL.

---

## 2. Таблицы слоя DDS

| Таблица | Статус | Используемые поля / назначение |
|---|---|---|
| `dds.dm_couriers` | **Новая**, создаётся в этом проекте | `id`, `courier_id` (business key), `courier_name` — справочник курьеров |
| `dds.fct_deliveries` | **Новая**, создаётся в этом проекте | `id`, `delivery_id` (business key, UNIQUE), `order_ts_id` (FK), `delivery_ts_id` (FK), `order_id` (FK), `restaurant_id` (FK), `courier_id` (FK), `address`, `rate` (nullable), `tip_sum` |
| `dds.dm_orders` | **Уже есть**, загружается `orders_stg_to_dds` из `stg.ordersystem_orders` | `id`, `order_key`, `timestamp_id`, `restaurant_id`, `user_id` |
| `dds.dm_timestamps` | **Уже есть**, загружается `timestamps_stg_to_dds` | `id`, `ts`, `year`, `month` — для `settlement_year/month` |
| `dds.fct_product_sales` | **Уже есть** | `order_id`, `total_sum` — источник `orders_total_sum` |
| `dds.dm_restaurants` | **Уже есть** | `id`, `restaurant_id` — используется для резолва `order_id` по паре `(order_key, restaurant_id)` |
| `dds.dm_users` | **Уже есть** | не используется в витрине, но нужен для загрузки `dm_orders` |

Недостающие таблицы, создаваемые в этом проекте:

- **`dds.dm_couriers`** — справочник курьеров;
- **`dds.fct_deliveries`** — факт доставок.

### Семантика FK в `fct_deliveries`

- `order_id` → `dds.dm_orders.id` через пару `(order_key = object_value->>'order_id', restaurant_id = dm_restaurants.id по stg.restaurant_id)`;
- `restaurant_id` → `dds.dm_restaurants.id` — из `dm_orders.restaurant_id` (канонический суррогат, не из stg);
- `courier_id` → `dds.dm_couriers.id` по `dm_couriers.courier_id = object_value->>'courier_id'`;
- `order_ts_id` → `dds.dm_timestamps.id` по `dm_timestamps.ts = object_value->>'order_ts'` (**дата заказа**);
- `delivery_ts_id` → `dds.dm_timestamps.id` по `dm_timestamps.ts = object_value->>'delivery_ts'` (дата доставки).

---

## 3. Сущности API и поля для загрузки

Все stg-таблицы имеют общую структуру:

```
id            int PK IDENTITY
object_id     varchar       — бизнес-ключ из API
object_value  text (JSON)   — исходный объект
update_ts     timestamp     — время загрузки в stg
```

В `stg.deliveriessystem_deliveries` дополнительно `restaurant_id varchar NOT NULL` (бизнес-ключ ресторана, в разрезе которого запрошены доставки) и составной ключ `UNIQUE (restaurant_id, object_id)`.

DAG `stg_deliveries_system` (каждые 15 минут):

- `load_restaurants` — полная перезагрузка (нужны только для того, чтобы получить список `restaurant_id` для запросов `/deliveries`);
- `load_couriers` — полная перезагрузка (справочник);
- `load_deliveries` — для каждого ресторана из `stg.deliveriessystem_restaurants`: `GET /deliveries?restaurant_id=X&from=...&to=...`, инкремент по `delivery_ts` через `from`/`to`.

### Сущность `couriers` — эндпоинт `/couriers`

STG-таблица: `stg.deliveriessystem_couriers`.

| Поле API | Поле в JSON (`object_value`) | Куда попадает в DDS |
|---|---|---|
| `id` | `object_id` (бизнес-ключ) | `dds.dm_couriers.courier_id` |
| `name` | `name` | `dds.dm_couriers.courier_name` |

**Инкремент:** API не поддерживает фильтр по времени и не отдаёт `update_ts` → полная перезагрузка + `ON CONFLICT (courier_id) DO UPDATE`. Чекпоинт `last_loaded_ts` — только для лога.

### Сущность `deliveries` — эндпоинт `/deliveries`

STG-таблица: `stg.deliveriessystem_deliveries`. Запрос:

```
GET /deliveries?restaurant_id={X}&from={from}&to={to}
    &sort_field=_id&sort_direction=asc&limit=N&offset=K
```

| Поле API | Поле в JSON (`object_value`) | Куда попадает в DDS |
|---|---|---|
| `delivery_id` | `delivery_id` | `dds.fct_deliveries.delivery_id` (бизнес-ключ, UNIQUE) |
| `order_id` | `order_id` | `dds.fct_deliveries.order_id` — суррогатный, резолв по паре `(order_key, restaurant_id)` в `dm_orders` |
| `courier_id` | `courier_id` | `dds.fct_deliveries.courier_id` — суррогатный, резолв по `dm_couriers.courier_id` |
| `order_ts` | `order_ts` | `dds.fct_deliveries.order_ts_id` — суррогатный, `dm_timestamps.id` по `ts` |
| `delivery_ts` | `delivery_ts` | `dds.fct_deliveries.delivery_ts_id` — суррогатный, `dm_timestamps.id` по `ts` |
| `address` | `address` | `dds.fct_deliveries.address` |
| `rate` | `rate` | `dds.fct_deliveries.rate` (nullable — доставка может быть ещё не оценена) |
| `tip_sum` | `tip_sum` | `dds.fct_deliveries.tip_sum` (в DDL `DEFAULT 0 NOT NULL`; в loader — `doc.get("tip_sum") or 0`) |
| — | `stg.restaurant_id` (из параметра запроса) | `dds.fct_deliveries.restaurant_id` — резолв через `dm_orders.restaurant_id` (канонический суррогат) |
| `order_id` (как ключ) | `order_id` + `stg.restaurant_id` | пара для матчинга `dm_orders` — оба бизнес-ключа, чтобы не поймать чужой `order_id` при неуникальном `order_key` |
| `sum` | `sum` | **не используется** — сумма заказа берётся из `fct_product_sales` |

**Инкремент:** API поддерживает `from`/`to` (фильтр по `delivery_ts`, формат `%Y-%m-%d %H:%M:%S`). Чекпоинт — `last_loaded_ts` в `deliveriessystem_deliveries_origin_to_stg_workflow`. Окно `[last_loaded_ts, now)` общее для всех ресторанов; чекпоинт сдвигается один раз после прохода по всем ресторанам (при падении на середине — повторный запуск начнёт с того же окна, upsert по `(restaurant_id, object_id)` перезапишет без дублей).

### Сущность `restaurants` — эндпоинт `/restaurants`

STG-таблица: `stg.deliveriessystem_restaurants`.

| Поле API | Поле в JSON (`object_value`) | Куда попадает в DDS |
|---|---|---|
| `id` | `object_id` | — |
| `name` | `name` | — |

**Назначение:** для витрины `cdm.dm_courier_ledger` рестораны **не нужны напрямую**. Таска `load_restaurants` в DAG `stg_deliveries_system` кладёт их в stg, чтобы `load_deliveries` мог получить список `restaurant_id` для запросов `/deliveries`. В `dds.dm_restaurants` эти данные **не идут** — там уже есть рестораны из `stg.ordersystem_restaurants` (другой источник).

---

## 4. Источники `dds.dm_timestamps`

`timestamps_loader.py` пишет в `dm_timestamps` из **трёх** источников, дедуплицируя по `ts` через `WHERE NOT EXISTS`:

| Источник | Поле-источник | Для чего используется |
|---|---|---|
| `stg.ordersystem_orders` | `statuses.dttm` (CLOSED/CANCELLED) | timestamp закрытия/отмены заказа (для `dm_orders.timestamp_id`) |
| `stg.deliveriessystem_deliveries` | `object_value->>'order_ts'` | дата заказа → `fct_deliveries.order_ts_id` |
| `stg.deliveriessystem_deliveries` | `object_value->>'delivery_ts'` | дата доставки → `fct_deliveries.delivery_ts_id` |

`order_ts` из deliveries и `dttm` из orders могут слегка отличаться (разные источники), поэтому `NOT EXISTS` дедуплицирует только точные совпадения. Если у вас появится расхождение в доли секунды — это создаст две записи в `dm_timestamps`, обе попадут в правильный месяц; `deliveries_loader` использует именно ту, что совпадает с `order_ts` до микросекунды.

---

## 5. Итоговый поток данных

```
┌── DAG: stg_deliveries_system (15 мин)
│   ├─ /couriers    → stg.deliveriessystem_couriers    (full reload, upsert)
│   ├─ /restaurants → stg.deliveriessystem_restaurants (full reload, upsert, для списка restaurant_id)
│   └─ /deliveries  → для каждого restaurant_id из stg.deliveriessystem_restaurants:
│                       GET /deliveries?restaurant_id=X&from&to
│                     → stg.deliveriessystem_deliveries
│                         (object_id, restaurant_id, object_value, update_ts)
│                         UNIQUE (restaurant_id, object_id)
│
├── DAG: dds_dm_dag (30 мин)
│   ├─ dm_timestamps   ← order_ts (из orders.statuses + deliveries) и delivery_ts (из deliveries)
│   ├─ dm_couriers     ← stg.deliveriessystem_couriers
│   ├─ dm_orders       ← stg.ordersystem_orders (status CLOSED/CANCELLED)
│   ├─ fct_product_sales
│   └─ fct_deliveries  ← stg.deliveriessystem_deliveries
│         order_ts_id    = dm_timestamps.id (дата ЗАКАЗА)
│         delivery_ts_id = dm_timestamps.id (дата ДОСТАВКИ)
│         order_id       = dm_orders.id по паре (order_key, restaurant_key)
│         restaurant_id  = dm_orders.restaurant_id
│         courier_id     = dm_couriers.id по courier_key
│
└── DAG: cdm_dm_dag (5,35 * * * *)
    ├─ dm_settlement_report
    └─ dm_courier_ledger ← считает по order_ts_id (дата ЗАКАЗА)
```