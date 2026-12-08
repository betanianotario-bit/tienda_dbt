select
    cast(id as integer)                as producto_id,
    title                              as producto,
    category                           as categoria,
    coalesce(nullif(trim(brand), ''), 'Sin marca') as marca,
    cast(price as double)              as precio_lista_usd,
    cast(rating as double)             as rating,
    cast(stock as integer)             as stock,
    _airbyte_extracted_at              as cargado_en
from {{ source('dummyjson', 'products') }}
