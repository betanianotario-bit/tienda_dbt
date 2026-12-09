"""Pipeline ELT tienda online: Airbyte (DummyJSON + OXR) -> dbt build."""
import os
import time
from pathlib import Path

import httpx
from dotenv import load_dotenv
from prefect import flow, task, get_run_logger
from prefect_dbt import PrefectDbtRunner, PrefectDbtSettings

load_dotenv(Path(__file__).parent / ".env")
API = os.environ["AIRBYTE_API_URL"]


def cabeceras() -> dict:
    """Pide un token nuevo a Airbyte (vence a los 15 minutos)."""
    r = httpx.post(f"{API}/applications/token", json={
        "client_id": os.environ["AIRBYTE_CLIENT_ID"],
        "client_secret": os.environ["AIRBYTE_CLIENT_SECRET"],
        "grant-type": "client_credentials"}, timeout=30)
    r.raise_for_status()
    return {"Authorization": f"Bearer {r.json()['access_token']}", "Accept": "application/json"}


@task(retries=1, retry_delay_seconds=60, task_run_name="sync-{nombre}")
def sync_airbyte(nombre: str, connection_id: str, timeout_min: int = 25) -> int:
    log = get_run_logger()
    r = httpx.post(f"{API}/jobs", json={"jobType": "sync", "connectionId": connection_id},
                   headers=cabeceras(), timeout=30)
    if r.status_code == 409:
        # Ya hay un sync corriendo para esta conexion: lo seguimos en vez de crear otro.
        r = httpx.get(f"{API}/jobs", params={"connectionId": connection_id, "limit": 1,
                      "orderBy": "createdAt|DESC"}, headers=cabeceras(), timeout=30)
        r.raise_for_status()
        job_id = r.json()["data"][0]["jobId"]
        log.info(f"{nombre}: ya habia un sync en curso, sigo el job {job_id}")
    else:
        r.raise_for_status()
        job_id = r.json()["jobId"]
        log.info(f"Sync {nombre} iniciado, job {job_id}")
    limite = time.time() + timeout_min * 60
    while time.time() < limite:
        time.sleep(15)
        estado = httpx.get(f"{API}/jobs/{job_id}", headers=cabeceras(), timeout=30).json()["status"]
        log.info(f"{nombre}: {estado}")
        if estado == "succeeded":
            return job_id
        if estado in {"failed", "cancelled"}:  # "incomplete" = Airbyte esta reintentando
            raise RuntimeError(f"Sync {nombre} termino en estado {estado}")
    raise TimeoutError(f"Sync {nombre} supero {timeout_min} minutos")


@task(retries=1, log_prints=True)
def build_dbt(select: str | None = None):
    settings = PrefectDbtSettings(project_dir=os.environ["DBT_PROJECT_DIR"],
                                  profiles_dir=os.environ["DBT_PROFILES_DIR"])
    comando = ["build"] + (["--select", select] if select else [])
    PrefectDbtRunner(settings=settings).invoke(comando)


@flow(name="Tienda online ELT", log_prints=True)
def tienda_pipeline(run_extract: bool = True, dbt_select: str | None = None):
    log = get_run_logger()
    if run_extract:
        # Ventas (DummyJSON): critico. Si falla, el pipeline se detiene.
        sync_airbyte("dummyjson", os.environ["CONN_DUMMYJSON"])
        # Cotizacion (OXR): opcional. Si falla, se sigue con la ultima cotizacion cargada.
        estado_oxr = sync_airbyte("open_exchange_rates", os.environ["CONN_OXR"],
                                  timeout_min=10, return_state=True)
        if estado_oxr.is_failed():
            log.warning("OXR fallo: se usa la ultima cotizacion disponible (ver test assert_cotizacion_reciente)")
    build_dbt(select=dbt_select)
    return {"status": "success"}


if __name__ == "__main__":
    tienda_pipeline.serve(
        name="tienda-diaria",
        cron="0 10 * * *",  # 10:00 UTC = 07:00 en Paraguay
        parameters={"run_extract": True, "dbt_select": None},
        tags=["mia03", "tienda"],
    )
