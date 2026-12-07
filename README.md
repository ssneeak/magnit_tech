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

# Домашнее задание 2. Пайплайн на Spark

Загружаем таблицы магазина из PostgreSQL в MinIO (бакет de-course) и считаем по ним витрину на PySpark. Код лежит в папке spark, по папке на каждую таблицу, в каждой пара файлов .py и .sh

| Слой | Таблицы | Как грузим |
|---|---|---|
| raw | orders, payments, events | инкремент за окно в 3 дня, при пустом приемнике полная загрузка |
| raw | customers, products, product_categories, order_items | полный снимок без партиций |
| staging | stg_orders, stg_payments | читаем raw только за окно |
| intermediate | int_orders_with_payments | заказы с итогами по платежам за окно |
| marts | fct_orders | заказы без тестовых за окно |

Окно - это [LOAD_DATE - 3 дня; LOAD_DATE). Записи идут через mode("overwrite") и partitionBy при partitionOverwriteMode=dynamic, то есть перезаписываются только партиции окна. Поэтому повторный запуск с той же датой не дает дублей и не трогает старые дни. pending-платежи (paid_at IS NULL) лежат в партиции __HIVE_DEFAULT_PARTITION__ и перечитываются при каждом запуске

Ответы на вопросы задания написаны комментариями в spark/raw/customers/customers.py, orders/orders.py, payments/payments.py и order_items/order_items.py

## Запуск

Нужен стенд практики 7. Репозиторий клонируем в папку study стенда, тк она примонтирована в ubuntu-vm как /home/student/study

```bash
git clone https://github.com/ssneeak/magnit_tech.git <папка стенда>/study/store_hse
```

Перед первым запуском в MinIO должен быть бакет de-course (раздел 0 ноутбука Practice_7_spark.ipynb). Один скрипт запускается так:

```bash
docker exec ubuntu-vm bash -c 'cd /home/student/study/store_hse/spark/raw/orders && bash orders.sh --load-date 2026-03-05'
```

Автопроверки за одну дату:

```bash
docker exec ubuntu-vm bash -c 'cd /home/student/study/store_hse/spark_check && bash run_check.sh --load-date 2026-03-05 --log-file checks.log'
```

runner.sh запускаем с компьютера, а не из ubuntu-vm. Он сам вызывает docker exec ubuntu-vm, а внутри контейнера docker нет

```bash
bash <папка стенда>/study/store_hse/spark_check/runner.sh
```

За 2026-03-05 и 2026-03-06 все проверки проходят. Повторный запуск за 2026-03-06 перезаписал в инкрементных таблицах только партиции 2026-03-03, 2026-03-04, 2026-03-05 и партицию pending, остальные дни не изменились. Полные снимки перезаписываются целиком, как и должны

## Что заметили

int_orders_with_payments по заданию читает и заказы, и платежи только за окно. Например, заказ 107 создан 2026-03-04, а возврат по нему прошел 2026-03-05. Запуск за 2026-03-05 возврата еще не видит, и у заказа net_paid_amount = 700. Запуск за 2026-03-06 видит оба события и исправляет итог на 0

Так работает, пока возврат приходит не позже чем через 2 дня после заказа. В наших данных так и есть, самый поздний возврат приходит через 2 дня. Если возврат придет через 3 дня и позже, то заказ к этому моменту уже выйдет из окна, итоги по нему не пересчитаются и возврат в них не попадет

# Домашнее задание 3. Ежедневный пайплайн на Airflow, Trino и Iceberg

## Таблицы витрин

Типы колонок я не угадывал. Сначала запустил staging.sql и intermediate.sql, а потом посмотрел через describe output, какие типы выдают запросы из facts.sql и dimensions.sql

| Таблица | Партиции | Что учел в типах |
|---|---|---|
| fct_orders | order_date | взял DDL из задания как есть |
| fct_order_items | order_date | line_amount запрос считает как decimal(23,2). Я проверил, что Trino нормально кладет его в decimal(12,2), и оставил decimal(12,2), как у остальных денег |
| dim_customers | нет | confirmed_revenue запрос сам приводит к decimal(18,2), поэтому взял этот же тип. first_confirmed_at это момент покупки, то есть timestamp(6) |
| dim_products | нет | все поля из источника, integer и varchar |
| dim_dates | нет | order_date это день, то есть date. year, quarter, month и day_of_week Trino возвращает как bigint |

Везде стоит if not exists, поэтому DDL можно запускать повторно

## DAG hw3_shop

В DAG пять задач по цепочке staging, intermediate, facts, dimensions, check. Каждая задача читает свой файл из sql и выполняет его через подключение trino_shop. В facts и check вместо {{ ds }} я подставляю дату запуска. Если check_day.sql что-то вернул, задача падает, и в ошибке видно дату и нарушения

Расписание @daily, то есть каждый день в полночь считается предыдущий день. Границы истории я взял по датам заказов в raw: start_date 2026-03-01 и end_date 2026-07-11, а catchup=True догоняет все эти дни. Даты стоят в UTC, тк с московским временем ds сдвигается на день и первый запуск получается за 28 февраля. Одновременно идет только один запуск, у задач две повторные попытки через минуту

## Как запускал

Все команды из папки lakehouse

```bash
docker compose up -d --build
docker compose logs init-raw
```

Потом выполнил sql/ddl.sql в Trino (localhost:8195), создал в Airflow (localhost:8194) подключение trino_shop по таблице из задания и снял hw3_shop с паузы. Для report.py нужен пакет trino, я ставил его в отдельное окружение, чтобы не трогать системный Python

```bash
python3 -m venv .venv
.venv/bin/pip install trino
.venv/bin/python report.py
```

## Что получилось

Все 133 плановых запуска прошли успешно. После них я сделал первый отчет report_2026-12-07_19-43-32_472119.tsv: в нем 133 дня, и у всех matches_source=true

| Показатель | Получилось |
|---|---|
| Заказы | 135 |
| Подтвержденные заказы | 106 |
| Подтвержденная выручка | 91 620.00 |
| Позиции | 425 |
| Клиенты | 40 |
| Товары | 13 |
| Дни календаря | 133 |

Потом я пересчитал 6 марта: очистил задачу staging этого запуска вместе со всеми следующими задачами, без Past и Future (это то же самое, что Clear с Downstream в Grid). Все пять задач снова прошли, за этот день по-прежнему один подтвержденный заказ на 100.00. Второй отчет report_2026-12-07_21-34-25_318303.tsv совпал с первым полностью, значит повторный расчет дня ничего не ломает
