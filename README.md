# Tienda online - Proyecto dbt (MIA 03, tareas 5 y 6)

Fuentes: DummyJSON (products, carts, users) y Open Exchange Rates (cotizacion PYG), cargadas por Airbyte en MotherDuck (base airbyte_curso).

## Capas
- staging (vistas, schema main_staging): limpieza, tipos y renombre de cada tabla de origen.
- intermediate (vista, main_intermediate): int_ventas_lineas desanida los carritos y consolida productos repetidos.
- marts (tablas, main_marts): obt_ventas_linea (OBT, grano un producto por carrito) y obt_cotizacion_diaria.

## Tests (dbt build: PASS=30, WARN=1)
- Generic: unique / not_null en claves, accepted_values en genero y rango_edad, relationships OBT -> productos y clientes.
- dbt-expectations (8): volumen de filas, rangos (cantidad, descuento, PYG por USD), unicidad compuesta, total bruto >= neto.
- Singular: assert_lineas_cuadran_con_carrito (error) y assert_cotizacion_reciente (warn).

## Hallazgo de calidad
El test de unicidad detecto 12 carritos con el mismo producto en dos lineas. Se consolidan en int_ventas_lineas (columna lineas_origen).

## Ejecutar
dbt deps
dbt build
dbt docs generate
