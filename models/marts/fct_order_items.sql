{{ config(distributed_by='order_id', orientation='column') }}

select
    order_item_id,
    order_id,
    product_id,
    customer_id,
    order_date,
    order_status,
    is_confirmed,
    quantity,
    unit_price,
    discount_amount,
    line_amount
from {{ ref('int_order_items_with_orders') }}
where not is_test_order
