with base as (
    select o.order_id, c.name as customer_name, o.order_date, s.status,
    s.shipped_at, s.delivered_at, 
    datediff('hour',s.shipped_at, s.delivered_at) as delivery_hours
    from {{ref('stg_orders')}} o 
    join {{ref('stg_shipments')}} s on o.order_id=s.order_id
    join {{ref('stg_customers')}} c on o.customer_id = c.customer_id
)

select *,
case when  delivery_hours>48 then 'delayed' else status end as final_status
from base