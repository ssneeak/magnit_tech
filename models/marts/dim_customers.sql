{{ config(distributed_replicated=true) }}

select
    c.customer_id,
    c.registered_at,
    c.city,
    c.acquisition_channel,
    o.first_confirmed_order_id,
    o.first_confirmed_at,
    coalesce(o.confirmed_orders_count, 0) as confirmed_orders_count,
    coalesce(o.confirmed_revenue, 0) as confirmed_revenue,
    o.customer_id is not null as is_buyer
from {{ ref('stg_shop__customers') }} as c
left join {{ ref('int_customer_confirmed_orders') }} as o
    on o.customer_id = c.customer_id
