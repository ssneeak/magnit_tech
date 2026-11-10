with confirmed_orders as (
    select
        order_id,
        customer_id,
        ordered_at,
        order_amount,
        row_number() over (partition by customer_id order by ordered_at, order_id) as order_number
    from {{ ref('int_orders_with_payments') }}
    where is_confirmed
      and not is_test_order
),

first_orders as (
    select
        customer_id,
        order_id as first_confirmed_order_id,
        ordered_at as first_confirmed_at
    from confirmed_orders
    where order_number = 1
),

totals as (
    select
        customer_id,
        count(*) as confirmed_orders_count,
        sum(order_amount) as confirmed_revenue
    from confirmed_orders
    group by customer_id
)

select
    t.customer_id,
    f.first_confirmed_order_id,
    f.first_confirmed_at,
    t.confirmed_orders_count,
    t.confirmed_revenue
from totals as t
join first_orders as f
    on f.customer_id = t.customer_id
