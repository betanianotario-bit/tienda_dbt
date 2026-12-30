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

## Tarea 7: Orquestación (Prefect) y dashboard (Metabase)

### Pipeline orquestado con Prefect

Archivo: `orquestacion/pipeline.py` · Deployment: `tienda-diaria` (todos los días a las 07:00, hora de Paraguay).

```
Airbyte: DummyJSON (crítico) ──► Airbyte: Open Exchange Rates (opcional) ──► dbt build
```

| Paso | Qué hace | Manejo de errores |
|---|---|---|
| `sync_airbyte` (DummyJSON) | Dispara la sincronización vía API pública de Airbyte (token Bearer) y espera a que termine | 1 reintento a los 60 s; timeout de 25 min; si ya hay un job corriendo (409) lo sigue en lugar de lanzar otro |
| `sync_airbyte` (OXR) | Sincroniza las cotizaciones | Opcional: timeout de 10 min; si falla, deja un aviso y el flujo continúa con la última cotización disponible |
| `build_dbt` | Corre `dbt build` (7 modelos + 24 tests) con `prefect-dbt` | Si un test falla, el flujo queda en error |

Credenciales en `orquestacion/.env` (no se sube al repositorio, está en `.gitignore`).

Decisiones y hallazgos:
- `threads: 1` en `profiles.yml`: con 4 hilos MotherDuck devolvía *write-write conflict* al construir modelos en paralelo.
- La sincronización de OXR devolvió "Bad request" en algunas corridas; por eso es un paso no bloqueante (`return_state=True`).

### Dashboard en Metabase: "Tienda online - Pipeline (Tarea 7)"

Fuente: modelo de Metabase **Ventas por línea (dbt)** = `select * from main_marts.obt_ventas_linea` (788 líneas de venta).

| # | Visualización | Tipo |
|---|---|---|
| 1 | Ventas netas (PYG) | Número |
| 2 | Ventas netas (USD) | Número |
| 3 | Carritos | Número (conteo distinto de `carrito_id`) |
| 4 | Ventas netas (PYG) por categoría | Barras horizontales |
| 5 | Top 10 marcas (PYG), excluyendo "Sin marca" | Barras horizontales |
| 6 | Ventas netas por género | Dona |
| 7 | Ventas por estado (EE.UU.) | Mapa de región (`estado_codigo`) |

**Filtros:** Categoría (`categoria`) y Género (`genero`), conectados a todas las tarjetas.

Lectura rápida: 208 carritos y ₲ 20.159 millones (USD 3,46 M) en ventas netas; las categorías *vehicle*, *motorcycle* y relojes concentran la mayor parte; los clientes hombres explican el 60 % de las ventas.

Nota de operación: al vencer la prueba de MotherDuck se pasó la organización al plan **Free** y se reinició el contenedor de Metabase (`docker restart metabase_duckdb`) para que vuelva a conectar.

### Cómo correr todo

```powershell
# 1. Airbyte y Metabase (Docker Desktop abierto)
abctl local install          # solo la primera vez; luego Airbyte queda en http://localhost:8000
docker start metabase_duckdb # http://localhost:3000

# 2. Pipeline
C:\mia03\dbt-env\Scripts\Activate.ps1
cd C:\mia03\tienda_dbt\orquestacion
prefect server start         # en otra terminal: http://127.0.0.1:4200
python pipeline.py           # registra y sirve el deployment tienda-diaria
```
