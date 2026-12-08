select
    cast(id as integer)                as cliente_id,
    firstName || ' ' || lastName       as cliente,
    cast(age as integer)               as edad,
    cast(floor(age / 10) * 10 as integer) || '-' || cast(floor(age / 10) * 10 + 9 as integer) as rango_edad,
    gender                             as genero,
    address ->> 'city'                 as ciudad,
    address ->> 'state'                as estado,
    address ->> 'stateCode'            as estado_codigo,
    _airbyte_extracted_at              as cargado_en
from {{ source('dummyjson', 'users') }}
