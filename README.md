# store_hse

Домашнее задание 5. Строим витрины интернет-магазина по схеме «звезда» на dbt в Greenplum

## Запуск

```bash
docker compose down -v && docker compose up -d
docker compose logs loader
docker compose run --rm dbt deps
docker compose run --rm dbt build
```

Перед сборкой нужен dbt deps (тк календарь собран через пакет dbt_utils, а папку dbt_packages в репозиторий не кладем). В конце сборки должно быть PASS=70 WARN=1 ERROR=0, про предупреждение написано ниже

## Модель данных

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : "customer_id"
    fct_orders ||--|{ fct_order_items : "order_id"
    dim_customers ||--o{ fct_order_items : "customer_id"
    dim_products ||--o{ fct_order_items : "product_id"
    dim_dates ||--o{ fct_order_items : "order_date"

    fct_orders {
        int order_id PK
        int customer_id FK
        date order_date
        numeric order_amount
        int items_count
        boolean is_confirmed
    }
    fct_order_items {
        text order_item_id PK
        int order_id FK
        int product_id FK
        int customer_id FK
        date order_date FK
        int quantity
        numeric line_amount
        boolean is_confirmed
    }
    dim_customers {
        int customer_id PK
        text city
        text acquisition_channel
        boolean is_buyer
    }
    dim_products {
        int product_id PK
        text brand
        text category_name
        text root_category_name
    }
    dim_dates {
        date date_day PK
        int year
        int month
        boolean is_weekend
    }
```

| Витрина | Одна строка - это | На какой вопрос отвечает |
|---|---|---|
| fct_orders | заказ | сколько заказов и какой средний чек |
| fct_order_items | товар в заказе | выручка по категориям и брендам, какие бренды чаще возвращают |
| dim_customers | клиент, в том числе без покупок | доля покупателей по каналам, средний чек по городам |
| dim_products | товар | к какому бренду и категории относится товар |
| dim_dates | день | выручка по месяцам и дням недели |

Подтвержденная покупка - это заказ со статусом paid, у которого есть хотя бы одна успешная оплата. Тестовые заказы в витрины не попадают

### Хранение в Greenplum

| Витрина | Распределение | Почему |
|---|---|---|
| fct_orders | distributed by (order_id) | по order_id заказы соединяют с позициями, ключ уникальный и строки лежат по сегментам ровно |
| fct_order_items | distributed by (order_id), колоночная | ключ такой же как у заказов, а таблица самая большая и отчеты читают из нее пару столбцов |
| dim_customers | distributed replicated | таблица маленькая, копия лежит на каждом сегменте и JOIN идет без пересылки строк |
| dim_products | distributed replicated | то же самое, товаров всего 13 |
| dim_dates | distributed replicated | то же самое, дней всего 133 |

Посмотрим на init/greenplum/load_raw.sql. Там raw.orders, raw.order_items и raw.payments распределены по order_id, то есть все строки одного заказа лежат на одном сегменте. Для fct_orders и fct_order_items берем тот же ключ. Тогда JOIN по order_id каждый сегмент делает сам и строки между сегментами не пересылаются

Если ключи сделать разными (например fct_orders распределить по customer_id), то строки одного заказа окажутся на разных сегментах. Значит перед JOIN Greenplum будет пересылать одну из таблиц по сети, и запрос станет медленнее

### Lineage

![lineage](docs/lineage.png)

## Что нашел тест

Тест assert_confirmed_orders_not_overcharged проверяет, что подтвержденному заказу не списали больше его суммы. Он выдает WARN на заказе 113. Сумма заказа 200, а успешных оплат две по 200 с разницей в минуту, то есть клиенту списали деньги дважды

Данные не трогаем, у теста стоит severity: warn. На выручку это не влияет, тк она считается по сумме заказа, а не по платежам

## Дополнительное задание

Выбрали пакет dbt_utils. Календарь dim_dates собираем макросом date_spine. Первый заказ был 2026-03-01, последний 2026-07-11. Конец в макросе ставим на день позже (тк date_spine последнюю дату не включает). Итого получаем 133 дня
