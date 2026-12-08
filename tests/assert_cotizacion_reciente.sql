{{ config(severity='warn') }}
select max(fecha) as ultima_cotizacion, current_date as hoy
from {{ ref('stg_oxr__cotizaciones') }}
where moneda = 'PYG'
having date_diff('day', max(fecha), current_date) > 7
