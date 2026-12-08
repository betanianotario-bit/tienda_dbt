with cotizacion_pyg as (
    select fecha, unidades_por_usd as pyg_por_usd
    from {{ ref('stg_oxr__cotizaciones') }}
    where moneda = 'PYG'
)
select
    l.linea_id, l.carrito_id, l.producto_id,
    p.producto, p.categoria, p.marca,
    l.cliente_id, c.cliente, c.edad, c.rango_edad, c.genero,
    c.ciudad, c.estado, c.estado_codigo,
    l.fecha_extraccion, l.cantidad, l.precio_unit_usd, l.descuento_pct,
    l.total_usd, l.total_neto_usd,
    t.fecha as fecha_cotizacion,
    t.pyg_por_usd,
    round(l.total_neto_usd * t.pyg_por_usd) as total_neto_pyg
from {{ ref('int_ventas_lineas') }} l
left join {{ ref('stg_dummyjson__products') }} p on p.producto_id = l.producto_id
left join {{ ref('stg_dummyjson__users') }} c on c.cliente_id = l.cliente_id
asof left join cotizacion_pyg t on l.fecha_extraccion >= t.fecha
