select fecha, moneda, unidades_por_usd
from {{ ref('stg_oxr__cotizaciones') }}
