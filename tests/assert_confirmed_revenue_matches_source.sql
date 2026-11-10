with source_total as (
    select sum(o.total_amount) as revenue
    from {{ source('shop', 'orders') }} as o
    where o.status = 'paid'
      and o.order_id in (
          select order_id
          from {{ source('shop', 'payments') }}
          where payment_status = 'success'
            and amount > 0
      )
),

mart_total as (
    select sum(order_amount) as revenue
    from {{ ref('fct_orders') }}
    where is_confirmed
)

select
    s.revenue as source_revenue,
    m.revenue as mart_revenue
from source_total as s
cross join mart_total as m
where s.revenue <> m.revenue
