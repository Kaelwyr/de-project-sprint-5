# DWH для расчётов с курьерами

## О проекте

Проект реализует многослойное хранилище данных (DWH) для расчётов с курьерами сервиса доставки. Задача — построить витрину `cdm.dm_courier_ledger`, из которой бизнес получает готовые суммы выплат каждому курьеру за расчётный месяц.

**Стек:** Python 3.9, Apache Airflow 2.3.0, PostgreSQL, MongoDB, REST API.

---

## 1. Требования к системе

### 1.1 Бизнес-требования

- **Целевая витрина:** `cdm.dm_courier_ledger` — суммы выплат каждому курьеру за предыдущий месяц.
- **Расчётное число:** 10-е число каждого месяца (в текущей реализации не влияет — витрина пересчитывается по батчам из DDS).
- **Период расчёта:** определяется по **дате оформления заказа**, а не по дате доставки. Заказ, оформленный `31.01 23:55` и доставленный `01.02 00:15`, попадает в январский отчёт.
- **Средний рейтинг курьера** за месяц не должен занижаться, если часть оценок отсутствует (NULL в `rate`).
- **Правила начисления:**
  - `order_processing_fee = orders_total_sum * 0.25`
  - `courier_order_sum` — по бакетам среднего рейтинга, применённым к **каждому заказу**:
    - `rate_avg < 4.0` → `GREATEST(order_total_sum * 0.05, 100)`
    - `rate_avg < 4.5` → `GREATEST(order_total_sum * 0.07, 200)`
    - `rate_avg < 4.9` → `GREATEST(order_total_sum * 0.08, 500)`
    - иначе → `GREATEST(order_total_sum * 0.10, 700)`
  - `courier_reward_sum = courier_order_sum + courier_tips_sum * 0.95`
- **Идемпотентность** — повторный запуск DAG'ов не создаёт дублей и не искажает суммы.

### 1.2 Технические требования

- **Многослойная архитектура:** STG → DDS → CDM.
- **Оркестратор:** Apache Airflow.
- **Регулярность обновления:** STG — каждые 15 минут, DDS — каждые 30 минут, CDM — 2 раза в час (после DDS).
- **Отказоустойчивость:** ретраи на внешние API, идемпотентные upsert-ы, независимые чекпоинты по слоям.
- **Разделение ответственности слоёв:** STG не зависит от DDS; DDS не зависит от CDM.

### 1.3 Источники данных

| Источник | Тип | Технология доступа | Сущности |
|---|---|---|---|
| `ordersystem` | MongoDB | `pymongo` + TLS-сертификат | рестораны, пользователи, заказы |
| `bonussystem` | PostgreSQL | `psycopg` | ранги, пользователи, бонусные события |
| `deliveriessystem` | REST API | `requests` (+ Retry) | курьеры, рестораны, доставки |

---

## 2. Архитектура

### 2.1 Слои DWH

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          ИСТОЧНИКИ                                      │
│  MongoDB (ordersystem)   PostgreSQL (bonussystem)   REST API (delivery) │
└────────────┬──────────────────────┬────────────────────────┬────────────┘
             │                      │                        │
             ▼                      ▼                        ▼
┌───────────────────────────────────────────────────────────────────────┐
│  STG (PostgreSQL, схема stg)                                          │
│  ─────────────────────────────────────────────────────────────        │
│  ordersystem_restaurants, ordersystem_users, ordersystem_orders       │
│  bonussystem_ranks, bonussystem_users, bonussystem_events             │
│  deliveriessystem_couriers, deliveriessystem_restaurants,             │
│  deliveriessystem_deliveries                                          │
│                                                                       │
│  Структура: id, object_id (business key), object_value (JSON),        │
│  update_ts, [доп. поля для составных ключей]                          │
└──────────────────────────────────┬────────────────────────────────────┘
                                   │
                                   ▼
┌───────────────────────────────────────────────────────────────────────┐
│  DDS (PostgreSQL, схема dds)                                          │
│  ─────────────────────────────────────────────────────────────        │
│  Измерения:  dm_users, dm_restaurants, dm_products, dm_couriers,      │
│              dm_timestamps                                            │
│  Факты:      dm_orders, fct_product_sales, fct_deliveries             │
└──────────────────────────────────┬────────────────────────────────────┘
                                   │
                                   ▼
┌───────────────────────────────────────────────────────────────────────┐
│  CDM (PostgreSQL, схема cdm)                                          │
│  ─────────────────────────────────────────────────────────────        │
│  dm_settlement_report   — расчёты с ресторанами (существующая)        │
│  dm_courier_ledger      — расчёты с курьерами (ЦЕЛЕВАЯ)               │
└───────────────────────────────────────────────────────────────────────┘
```

### 2.2 DAG'и Airflow

| DAG | Расписание | Слой | Назначение |
|---|---|---|---|
| `stg_bonus_system_ranks_dag` | `0/15 * * * *` | STG | загрузка рангов, пользователей и бонусных событий из PostgreSQL |
| `stg_order_system_restaurants` | `0/15 * * * *` | STG | загрузка ресторанов, пользователей и заказов из MongoDB |
| `stg_deliveries_system` | `0/15 * * * *` | STG | загрузка курьеров, ресторанов и доставок из REST API |
| `dds_dm_dag` | `0/30 * * * *` | DDS | STG → DDS (измерения и факты) |
| `cdm_dm_dag` | `5,35 * * * *` | CDM | DDS → CDM (витрины) |

### 2.3 Порядок и зависимости

```
stg_* DAG'и (все три)  ──►  dds_dm_dag  ──►  cdm_dm_dag
```

**Межслойные зависимости внутри `dds_dm_dag`:**

```
[users, couriers, restaurants, timestamps]  ──►  products  ──►  orders
                                                                    │
                                                ┌───────────────────┴────────────────────┐
                                                ▼                                        ▼
                                        fct_product_sales                       fct_deliveries
```

**Зависимости внутри `stg_deliveries_system`:**

```
load_restaurants  ──►  load_deliveries   (список restaurant_id для запросов)
load_couriers     ──►  load_deliveries
```

Между разными STG-DAG'ами явных зависимостей нет — они независимы.

---

## 3. Выполненная работа

### 3.1 Загрузка источника `ordersystem` (MongoDB) → STG

**Источник:** MongoDB-база `ordersystem` с коллекциями `restaurants`, `users`, `orders`.
**DAG:** `dags/stg/order_system_restaurants_dag/order_system_restaurants_dag.py`.

**Состав тасок:**

- `load_restaurants` — полная перезагрузка справочника ресторанов (upsert по `_id`);
- `load_users` — полная перезагрузка пользователей;
- `load_orders` — инкрементальная загрузка заказов по `update_ts` + `_id`, только `final_status IN ('CLOSED','CANCELLED')`.

**Исходники:** `dags/stg/order_system_restaurants_dag/`.

### 3.2 Загрузка источника `bonussystem` (PostgreSQL) → STG

**Источник:** PostgreSQL-база подсистемы бонусов.
**DAG:** `dags/stg/bonus_system_ranks_dag/bonus_system_ranks_dag.py`.

**Состав тасок:**

- `ranks_load` — справочник рангов;
- `users_load` — пользователи бонусной системы;
- `events_load` — бонусные события (инкрементально по `id`).

**Исходники:** `dags/stg/bonus_system_ranks_dag/`.

### 3.3 Загрузка источника `deliveriessystem` (REST API) → STG

**Источник:** REST API `https://d5d04q7d963eapoepsqr.apigw.yandexcloud.net`.
**Авторизация:** заголовки `X-Nickname`, `X-Cohort`, `X-API-KEY` — читаются из Airflow Variables `DELIVERIES_SYSTEM_API_*`.
**DAG:** `dags/stg/deliveries_system_dag/deliveries_system_dag.py`.

**Состав тасок:**

- `load_couriers` — `GET /couriers`, полная перезагрузка + upsert по `_id`;
- `load_restaurants` — `GET /restaurants`, полная перезагрузка + upsert по `_id`. Используется, чтобы получить список `restaurant_id` для запросов `/deliveries`;
- `load_deliveries` — для каждого ресторана из `stg.deliveriessystem_restaurants`:

  ```
  GET /deliveries?restaurant_id={X}&from={last_loaded}&to={now}
      &sort_field=_id&sort_direction=asc&limit=50&offset=K
  ```

  Инкремент по `delivery_ts` через `from`/`to`. Чекпоинт — `last_loaded_ts` в `stg.etl_settings`. Окно общее для всех ресторанов, сдвигается один раз после прохода по всем ресторанам.

**Реализация API-клиента:** `dags/lib/api_getter.py` — класс `api_request`, инкапсулирует `requests.Session` с `Retry` (backoff на 429/500/502/503/504), таймаутом 30 секунд и логированием.

**Схема STG-таблиц:**

```sql
stg.deliveriessystem_couriers       (id PK, object_id UNIQUE, object_value JSON, update_ts)
stg.deliveriessystem_restaurants    (id PK, object_id UNIQUE, object_value JSON, update_ts)
stg.deliveriessystem_deliveries     (id PK, object_id, restaurant_id, object_value JSON, update_ts,
                                     UNIQUE (restaurant_id, object_id))
```

**Исходники:** `dags/stg/deliveries_system_dag/`, `dags/lib/api_getter.py`.

### 3.4 Преобразование STG → DDS

**DAG:** `dags/dds/dds_load_dag/dds_load_dag.py`.

**Состав тасок и их бизнес-логика:**

| Таска | Целевая таблица | Логика |
|---|---|---|
| `users_load` | `dds.dm_users` | резолв пользователей по бизнес-ключу, upsert по `user_id` |
| `couriers_load` | `dds.dm_couriers` | резолв курьеров по бизнес-ключу, upsert по `courier_id` |
| `restaurants_load` | `dds.dm_restaurants` | резолв ресторанов, версионирование (`active_from`/`active_to`) |
| `timestamps_load` | `dds.dm_timestamps` | 3 источника: закрытие заказа (`orders.statuses`), `order_ts` из доставок, `delivery_ts` из доставок. Дедупликация по `ts` |
| `products_load` | `dds.dm_products` | резолв продуктов |
| `orders_load` | `dds.dm_orders` | инкремент по `(update_ts, id)`, upsert по `order_key` |
| `fct_product_sales_load` | `dds.fct_product_sales` | позиции заказов из MongoDB (order_system + bonus_system) |
| `fct_deliveries_load` | `dds.fct_deliveries` | резолв FK (`order_id` по паре `(order_key, restaurant_key)`; `courier_id`; `order_ts_id`/`delivery_ts_id` — оба timestamp). Инкремент по `(update_ts, id)`. `ON CONFLICT (delivery_id) DO UPDATE` |

**Особенности:**

- Каждый DAG-таск поддерживает **собственный чекпоинт** в `dds.etl_settings` (`workflow_key`).
- Формат чекпоинта — keyset `(update_ts, id)` (или `(update_ts, object_id)` для STG с varchar-ключами), что защищает от «плавающих» данных при upsert-ах.
- Все операции идемпотентны: повторный запуск не дублирует данные.

**Используемые библиотеки:** `psycopg` (v3, с `class_row` для типизированного маппинга), `pydantic`, `logging`.

**Исходники:** `dags/dds/dds_load_dag/`.

### 3.5 Расчёт витрины `cdm.dm_courier_ledger`

**DAG:** `dags/cdm/cdm_load_dag/cdm_load_dag.py`, таска `courier_ledger_load`.
**Модуль:** `dags/cdm/cdm_load_dag/courier_ledger_loader.py`.

**Логика (инкрементальная, батчами):**

1. Берём батч новых `fct_deliveries.id` (`id > last_loaded ORDER BY id LIMIT 500`).
2. Определяем «затронутые» пары `(courier_id, settlement_year, settlement_month)` — по `order_ts_id` (дата заказа).
3. Пересчитываем агрегаты **для всех доставок** из затронутых месяцев (не только из батча — иначе суммы неполные).
4. Записываем результат в `cdm.dm_courier_ledger` **без** `ON CONFLICT`: сначала весь расчёт материализуется в `TEMP TABLE _ledger_calc` (`ON COMMIT DROP`), затем отдельно выполняются:
   - `INSERT ... WHERE NOT EXISTS (...)` — только для новых пар `(courier_id, settlement_year, settlement_month)` (sequence `id` тратится только на реально новые строки, без «скачков» при upsert);
   - `UPDATE ... FROM _ledger_calc` — для уже существующих пар (sequence не тратится).
   
   После каждого батча `last_loaded_delivery_id` сохраняется в `etl_settings` и делается `commit`.

**Правила расчёта зашиты в SQL:**

- период — по `order_ts_id`;
- `rate_avg` — `avg(rate) FILTER (WHERE rate IS NOT NULL)`; месяцы без единой оценки **создают строку** с `rate_avg = NULL` (агрегат строится по всем доставкам месяца);
- `orders_total_sum` — `SUM(fct_product_sales.total_sum)` по `order_id` (с `coalesce(..., 0)`);
- `order_processing_fee = orders_total_sum * 0.25`;
- `courier_order_sum` — сумма по бакетам рейтинга **на каждый заказ**:
  - `rate_avg` is `NULL` → выплата за заказ `NULL`;
  - `rate_avg < 4.0` → `GREATEST(order_total_sum * 0.05, 100)`;
  - `rate_avg < 4.5` → `GREATEST(order_total_sum * 0.07, 150)`;
  - `rate_avg < 4.9` → `GREATEST(order_total_sum * 0.08, 175)`;
  - иначе → `GREATEST(order_total_sum * 0.10, 200)`;
- `courier_tips_sum` — `sum(tip_sum)`;
- `courier_reward_sum = courier_order_sum + courier_tips_sum * 0.95`.

**Исходники:** `dags/cdm/cdm_load_dag/courier_ledger_loader.py`.

### 3.6 Модель данных DDS (ER-диаграмма)

```
                 dm_users (id, user_id, name)
                          ▲
                          │
dm_restaurants ◄── dm_orders ──► dm_timestamps
(id, restaurant_id,   (id, order_key,   (id, ts, year,
 name, active_from,    order_status,     month, day,
 active_to)            timestamp_id,     date, time)
                       user_id,
                       restaurant_id)
                          ▲
                          │
       ┌──────────────────┴──────────────────┐
       │                                     │
fct_product_sales                    fct_deliveries
(id, product_id, order_id,           (id, delivery_id,
 count, price, total_sum,             order_ts_id, delivery_ts_id,
 bonus_payment, bonus_grant)          order_id, restaurant_id,
                                      courier_id, address,
                                      rate, tip_sum)
                                            ▲
                                            │
                                     dm_couriers (id, courier_id, courier_name)
```

### 3.7 Целевая витрина `cdm.dm_courier_ledger`

```sql
CREATE TABLE IF NOT EXISTS cdm.dm_courier_ledger (
	id int4 GENERATED ALWAYS AS IDENTITY NOT NULL,
	courier_id varchar NOT NULL,
	courier_name varchar NOT NULL,
	settlement_year smallint NOT NULL,
	settlement_month smallint NOT NULL,
	orders_count int NOT NULL,
	orders_total_sum numeric(14, 2)NOT NULL,
	rate_avg numeric(3,2),
	order_processing_fee numeric(14,2) NOT NULL,
	courier_order_sum numeric(14,2) DEFAULT 0 NOT NULL,
	courier_tips_sum numeric(14,2) DEFAULT 0 NOT NULL,
	courier_reward_sum numeric(14,2) DEFAULT 0 NOT NULL,
	
	CONSTRAINT dm_courier_ledger_pkey PRIMARY KEY (id),
	CONSTRAINT dm_courier_ledger_uq UNIQUE (courier_id, settlement_year, settlement_month),
    
	CONSTRAINT dm_courier_ledger_year_check CHECK (settlement_year BETWEEN 2022 AND 2500),
	CONSTRAINT dm_courier_ledger_month_check CHECK (settlement_month BETWEEN 1 AND 12),
	CONSTRAINT dm_courier_ledger_count_check CHECK (orders_count >= 0),
	CONSTRAINT dm_courier_ledger_orders_total_sum_check CHECK (orders_total_sum >= 0),
	CONSTRAINT dm_courier_ledger_rate_avg_check CHECK (rate_avg >= 0 AND rate_avg <= 5),
	CONSTRAINT dm_courier_ledger_courier_order_sum_check CHECK (courier_order_sum >= 0),
	CONSTRAINT dm_courier_ledger_courier_tips_sum_check CHECK (courier_tips_sum >= 0)
);
```

**Гранулярность:** один курьер × один месяц.

---

## 6. Структура проекта

```
dags/
├── lib/
│   ├── api_getter.py              # HTTP-клиент для REST API (новый)
│   ├── pg_connect.py              # обёртка над psycopg
│   ├── mongo_connect.py           # обёртка над pymongo
│   ├── connection_builder.py      # фабрика подключений
│   ├── settings_repository.py     # настройки для srv_wf_settings
│   ├── utils.py                   # содержит вспомогательные функции (чтение sql файлов)
│   └── dict_util.py               # json2str и пр.
│
├── db_migrator/                   # миграции (создание схем и таблиц)
│   └── init_schema_dag/
│       ├── init_schema_dag.py
│       ├── schema_init.py
│       └── ddl/
│
├── stg/
│   ├── order_system_restaurants_dag/
│   │   ├── order_system_restaurants_dag.py
│   │   ├── restaurants_loader.py
│   │   ├── users_loader.py
│   │   └── orders_loader.py
│   ├── bonus_system_ranks_dag/
│   │   ├── bonus_system_ranks_dag.py
│   │   ├── ranks_loader.py
│   │   ├── users_loader.py
│   │   └── events_loader.py
│   └── deliveries_system_dag/            # новый dag с загрузкой данных из api
│       ├── deliveries_system_dag.py
│       ├── couriers_loader.py
│       ├── restaurants_loader.py
│       └── deliveries_loader.py
│
├── dds/
│   └── dds_load_dag/
│       ├── dds_load_dag.py
│       ├── users_loader.py
│       ├── couriers_loader.py            # ← новыый загрузчик
│       ├── restaurants_loader.py
│       ├── products_loader.py
│       ├── timestamps_loader.py          # ← измененный загрузчик
│       ├── orders_loader.py
│       ├── product_sales_loader.py
│       └── deliveries_loader.py          # ← новыый загрузчик
│
└── cdm/
    └── cdm_load_dag/
        ├── cdm_load_dag.py
        ├── settlement_report_loader.py
        └── courier_ledger_loader.py      # ← целевая витрина
```

---

## 7. Запуск проекта

1. Установите Docker Desktop и убедитесь, что Docker запущен.
2. Скопируйте репозиторий на компьютер:
   ```bash
   git clone https://github.com/kaelwyr/de-project-sprint-5.git
   ```
3. Перейдите в папку проекта:
   ```bash
   cd de-project-sprint-5
   ```
4. Создайте `.env` файл и укажите:
    ```
    AIRFLOW_DAGS_DIR='.\src\dags'
    ```
5. Запустите локально команду:

```bash
docker run -d -p 3000:3000 -p 3002:3002 -p 15432:5432 cr.yandex/crp1r8pht0n0gl25aug1/de-pg-cr-af:latest
```


После того как запустится контейнер, вам будут доступны:
- Airflow
	- `localhost:3000/airflow`
- БД
	- `jovyan:jovyan@localhost:15432/de`

5. Откройте интерфейсы проекта:
   - Airflow: `http://localhost:3000/airflow`
   - База данных: `localhost:15432`, база `de`, пользователь и пароль `jovyan`
   - Metabase: `http://localhost:3333`. Подключение БД: `jdbc:postgresql://host.docker.internal:15432/de`, пользователь и пароль `jovyan`.

### 7.1 Подготовка окружения

1. Запусть DAG `db_migrator_init_schema`
2. Создать Airflow Variables:

   ```
   PG_WAREHOUSE_CONNECTION           — подключение к DWH (PostgreSQL)
   PG_ORIGIN_BONUS_SYSTEM_CONNECTION — подключение к bonus_system
   MONGO_DB_CERTIFICATE_PATH         — подключение к order_system
   MONGO_DB_USER
   MONGO_DB_PASSWORD
   MONGO_DB_REPLICA_SET
   MONGO_DB_DATABASE_NAME
   MONGO_DB_HOST
   DELIVERIES_SYSTEM_API_URL         — подключение к delivery_system
   DELIVERIES_SYSTEM_API_NICKNAME
   DELIVERIES_SYSTEM_API_COHORT
   DELIVERIES_SYSTEM_API_KEY
   ```
  _Данные для переменных брать из 5 спринта на Yandex Practicum._

3. Включить DAG'и в Airflow UI.

    Порядок «холодного старта»:

    1. Все три `stg_*_dag` — наполняют STG.
    2. `dds_dm_dag` — заполняет DDS.
    3. `cdm_dm_dag` — считает витрины.

    Со второго цикла всё идёт по расписанию (STG каждые 15 минут, DDS — 30, CDM — 5/35).


---

## 9. Тестирование витрины `cdm.dm_courier_ledger`

### 9.1 Подход

Тест формулы витрины, изолированный от прода. Все тестовые объекты живут в отдельной схеме `public_test` — `dds.*`, `cdm.*` не затрагиваются, прод-пайплайн можно запускать параллельно.

SQL витрины — точная копия прод-`courier_ledger_create_temp_tbl.sql`. Тест проверяет **реальную формулу**, а не переписанную.

### 9.2 DAG `courier_ledger_test_dag`

Ручной DAG (`schedule_interval=None`), четыре последовательные таски:

| Таска | SQL-файл | Что делает |
|---|---|---|
| `init_test_schema` | `00_init_schema.sql` | Пересоздаёт `public_test.*` (`DROP ... CASCADE` + `CREATE`) |
| `seed_test_data` | `01_seed_dds_test_data.sql` | 8 тестовых кейсов + в ожидаемый результат в `_expected` |
| `fill_actual` | `02_couriers_ledger_actual.sql` | Прогон SQL витрины → `_actual` |
| `courier_ledger_test` | `03_check_actual_vs_expected.sql` | `FULL OUTER JOIN` + `IS DISTINCT FROM`, `PASS/FAIL` в `testing_result` |

При `FAIL` таска падает с `ValueError` — DAG краснеет в UI.

### 9.3 Покрытие (8 кейсов)

| Кейс (`test_courier_*`) | Что проверяет |
|---|---|
| `mixed_rates` | Микс ставок, `rate_avg = 4.00` → 7%, min 150 |
| `top_rate` | `rate_avg = 5.00` → 10%, min 200; `SUM` из двух строк `fct_product_sales` |
| `min_payout` | `rate_avg = 2.50` → 5%, min 100 |
| `boundary_4_5` | Ровно `4.50` → третья ветка (8%, min 175) |
| `boundary_4_9` | Ровно `4.90` → четвёртая ветка (10%, min 200) |
| `overnight_order` | Заказ 31.05 23:50, доставка 01.06 → учёт в мае по `order_ts` |
| `mixed_null_rates` | rates 3, 5, NULL → NULL исключён из avg, заказ оплачен |
| `all_null_rates` | Все NULL → `rate_avg = NULL`, `courier_order_sum = 0` |

Покрыты все 4 минимума ТЗ (100/150/175/200), границы бакетов 4.0/4.5/4.9, «ночной» заказ, NULL-рейтинги.

### 9.4 Запуск

1. DAG `db_migrator_init_schema` отработал.
2. Airflow Variable `couriers_ledger_test_path` = `/src/dags/tests/courier_ledger_test/sql`.
3. Trigger `courier_ledger_test_dag` в UI.
4. Результат:
   ```sql
   SELECT test_date_time, test_name, test_result
   FROM public_test.testing_result
   WHERE test_name = 'courier_ledger_test'
   ORDER BY id DESC LIMIT 1;
   ```

### 9.5 Ограничения
- Тестируется только формула витрины; DDS-трансформации и идемпотентность прод-лоадера не проверяются.
- 02_couriers_ledger_actual.sql — копия прод-SQL. При изменении формулы витрины в проде правку нужно синхронно внести и сюда.


## 10. Результат

- Построен многослойный DWH (STG → DDS → CDM) с независимыми чекпоинтами в `srv_wf_settings` и идемпотентными upsert-ами.
- Целевая витрина `cdm.dm_courier_ledger` рассчитывает выплаты по правилам ТЗ, включая граничные случаи (NULL-рейтинги, ночные заказы, границы бакетов).
- Витрина `cdm.dm_settlement_report` рассчитывает взаиморасчёты с ресторанами, которые высчитываются на основе данных из подсистемы обработки заказов и данных по оплатам бонусами.
- Реализован тест витрины с тестовым набором из 8 кейсов, изолированный от прода в схеме `public_test`.
- Созданы примеры дэшбордов в Metabase по данным витрин.

### 10.1 Примеры дэшбордов
- [Пример Дэшборда из витрины `cdm.dm_courier_ledger`](https://github.com/Kaelwyr/de-project-sprint-5/blob/working-on-project/Dashboard%20%D0%92%D0%B7%D0%B0%D0%B8%D0%BC%D0%BE%D1%80%D0%B0%D1%81%D1%87%D0%B5%D1%82%D1%8B%20%D1%81%20%D0%BA%D1%83%D1%80%D1%8C%D0%B5%D1%80%D0%B0%D0%BC%D0%B8.pdf)
- [Пример Дэшборда из витрины `cdm.dm_settlement_report`](https://github.com/Kaelwyr/de-project-sprint-5/blob/working-on-project/Dashboard%20%D0%92%D0%B7%D0%B0%D0%B8%D0%BC%D0%BE%D1%80%D0%B0%D1%81%D1%87%D0%B5%D1%82%D1%8B%20%D1%81%20%D1%80%D0%B5%D1%81%D1%82%D0%BE%D1%80%D0%B0%D0%BD%D0%B0%D0%BC%D0%B8.pdf)
