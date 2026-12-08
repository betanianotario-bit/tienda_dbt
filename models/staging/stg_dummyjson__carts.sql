select
    cast(id as integer)                as carrito_id,
    cast(userId as integer)            as cliente_id,
    cast(total as double)              as total_usd,
    cast(discountedTotal as double)    as total_neto_usd,
    products                           as productos_json,
    cast(_airbyte_extracted_at as date) as fecha_extraccion
from {{ source('dummyjson', 'carts') }}
