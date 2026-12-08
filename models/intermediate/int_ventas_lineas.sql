-- DummyJSON repite a veces el mismo producto dentro de un carrito (12 casos).
-- Se consolidan para respetar el grano: un producto por carrito.
with lineas as (
    select carrito_id, cliente_id, fecha_extraccion,
           unnest(cast(productos_json as json[])) as p
    from {{ ref('stg_dummyjson__carts') }}
),
detalle as (
    select
        carrito_id,
        cliente_id,
        fecha_extraccion,
        cast(p ->> 'id' as integer)             as producto_id,
        cast(p ->> 'quantity' as integer)       as cantidad,
        cast(p ->> 'price' as double)           as precio_unit_usd,
        cast(p ->> 'total' as double)           as total_usd,
        cast(p ->> 'discountedTotal' as double) as total_neto_usd
    from lineas
)
select
    carrito_id || '-' || producto_id          as linea_id,
    carrito_id,
    cliente_id,
    producto_id,
    sum(cantidad)                             as cantidad,
    max(precio_unit_usd)                      as precio_unit_usd,
    round(100 * (1 - sum(total_neto_usd) / nullif(sum(total_usd), 0)), 2) as descuento_pct,
    sum(total_usd)                            as total_usd,
    sum(total_neto_usd)                       as total_neto_usd,
    count(*)                                  as lineas_origen,
    fecha_extraccion
from detalle
group by carrito_id, cliente_id, producto_id, fecha_extraccion
