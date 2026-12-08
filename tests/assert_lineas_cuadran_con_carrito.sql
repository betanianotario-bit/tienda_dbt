with lineas as (
    select carrito_id, sum(total_neto_usd) as suma_lineas
    from {{ ref('int_ventas_lineas') }}
    group by carrito_id
)
select c.carrito_id, c.total_neto_usd, l.suma_lineas
from {{ ref('stg_dummyjson__carts') }} c
left join lineas l using (carrito_id)
where l.suma_lineas is null
   or abs(c.total_neto_usd - l.suma_lineas) > 0.05
