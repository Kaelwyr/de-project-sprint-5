# Проектирование DWH для добавления deliveries_system

## Список полей

Список полей, которые необходимы для витрины `cdm.dm_courier_ledger`.

| Поле витрины | Назначение | Источник / расчёт |
|---|---|---|
| `courier_id` | Идентификатор курьера | `dds.dm_couriers.courier_id` |
| `courier_name` | Имя курьера | `dds.dm_couriers.name` |
| `settlement_year` | Год расчёта | Из `dds.dm_timestamps` по `dds.fct_deliveries.order_ts` |
| `settlement_month` | Месяц расчёта | Из `dds.dm_timestamps` по `dds.fct_deliveries.order_ts` |
| `orders_count` | Количество заказов курьера за месяц | Кол-во доставок/заказов из `dds.fct_deliveries` |
| `orders_total_sum` | Общая сумма заказов | Сумма суммы заказа из `dds.dm_orders` |
| `rate_avg` | Средний рейтинг курьера | Среднее `dds.fct_deliveries.rate` |
| `order_processing_fee` | Комиссия обработки заказа | Генерируемое поле: `orders_total_sum * 0.25` |
| `courier_order_sum` | Сумма выплаты курьеру за заказы | Расчёт по правилам выплат на основе суммы заказа и рейтинга |
| `courier_tips_sum` | Сумма чаевых курьеру | Сумма `dds.fct_deliveries.tip_sum` |
| `courier_reward_sum` | Итоговое вознаграждение курьера | Генерируемое поле: `courier_order_sum + courier_tips_sum * 0.95` |

## Список таблиц в слое DDS

Список таблиц в слое DDS, из которых берутся поля для витрины.

| Таблица DDS | Статус | Используемые поля / назначение |
|---|---|---|
| `dds.dm_couriers` | Новая, создаётся в DDL | `id`, `courier_id`, `name` — справочник курьеров |
| `dds.fct_deliveries` | Новая, создаётся в DDL | `delivery_id`, `order_id` (FK), `order_ts` (FK), `courier_id` (FK), `delivery_ts`, `rate`, `tip_sum` — факты доставок |
| `dds.dm_orders` | Уже есть в хранилище, ссылка есть в DDL через FK | `id`, сумма заказа (`total_sum` / аналогичное поле по фактической схеме) — для `orders_total_sum` |
| `dds.dm_timestamps` | Уже есть в хранилище, ссылка есть в DDL через FK | `id`, `year`, `month` — для `settlement_year`, `settlement_month` |
| `dds.dm_restaurants` | Уже есть в хранилище |  `id`, `name` — используется для загрузки ресторанов, в витрине не используется |

Недостающие таблицы, которые нужно создать:

- `dds.dm_couriers` — справочник курьеров;
- `dds.fct_deliveries` — факты доставок.

> Данные в DDS попадают из STG-слоя, где каждая запись хранится как JSON в поле `object_value`. Разбор JSON и раскладка по полям DDS выполняются в DAG `dds_load_dag`.

## Список сущностей и полей из API

> На основе таблиц DDS, необходимых для витрины `cdm.dm_courier_ledger`.
> В STG все сущности имеют одинаковую структуру: `object_id` — бизнес-ключ объекта из API, `object_value` — JSON-представление объекта, `update_ts` — время загрузки.

### Сущность `couriers`

STG-таблица: `stg.deliveriessystem_couriers` (`object_id`, `object_value`, `update_ts`).

| Поле API | Поле в JSON (`object_value`) | Поле DDS |
|---|---|---|
| `id` | `object_id` (бизнес-ключ курьера) | `dds.dm_couriers.courier_id` |
| `name` | `name` | `dds.dm_couriers.name` |

### Сущность `deliveries`

STG-таблица: `stg.deliveriessystem_deliveries` (`object_id`, `object_value`, `update_ts`).

| Поле API | Поле в JSON (`object_value`) | Поле DDS |
|---|---|---|
| `delivery_id` | `delivery_id` (или `object_id`) | `dds.dm_deliveries.delivery_id` |
| `order_id` | `order_id` | `dds.dm_deliveries.order_id` — **суррогатный ID** из `dds.dm_orders.id`, полученный по бизнес-ключу `order_id` |
| `order_ts` | `order_ts` | `dds.dm_deliveries.order_ts` — **суррогатный ID** из `dds.dm_timestamps.id`, полученный по timestamp заказа |
| `courier_id` | `courier_id` | `dds.dm_deliveries.courier_id` — **суррогатный ID** из `dds.dm_couriers.id`, полученный по бизнес-ключу `courier_id` |
| `address` | `address` | `dds.dm_deliveries.address` |
| `delivery_ts` | `delivery_ts` | `dds.dm_deliveries.delivery_ts` |
| `rate` | `rate` | `dds.dm_deliveries.rate` |
| `tip_sum` | `tip_sum` | `dds.dm_deliveries.tip_sum` |

> При загрузке в `dds.dm_deliveries` для полей `order_id`, `order_ts` и `courier_id` выполняется поиск соответствующих суррогатных ключей в `dds.dm_orders`, `dds.dm_timestamps` и `dds.dm_couriers`.

### Сущность `restaurants`

STG-таблица: `stg.deliveriessystem_restaurants` (`object_id`, `object_value`, `update_ts`).

Для витрины `cdm.dm_courier_ledger` не требуется. Но будет загружено в `dm_restaurants`.

| Поле API | Поле в JSON (`object_value`) | Поле DDS |
|---|---|---|
| `id` | `object_id` (бизнес-ключ ресторана) | `dds.dm_restaurants.id` |
| `name` | `name` | `dds.dm_restaurants.name` |