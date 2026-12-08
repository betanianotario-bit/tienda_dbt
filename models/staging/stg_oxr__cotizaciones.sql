with por_dia as (
    select
        cast(to_timestamp("timestamp") as date) as fecha,
        rates,
        _airbyte_extracted_at
    from {{ source('oxr', 'open_exchange_rates') }}
    qualify row_number() over (
        partition by cast(to_timestamp("timestamp") as date)
        order by _airbyte_extracted_at desc) = 1
),
monedas as (
    select fecha, unnest(json_keys(rates)) as moneda, rates
    from por_dia
)
select
    fecha,
    moneda,
    cast(json_extract_string(rates, moneda) as double) as unidades_por_usd
from monedas
where moneda in ('PYG', 'USD', 'BRL', 'ARS', 'EUR')
