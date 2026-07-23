"""Extração de dados da API de Agregados/SIDRA do IBGE."""
import logging
from typing import Any

import requests
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

logger = logging.getLogger(__name__)

BASE_URL = "https://servicodados.ibge.gov.br/api/v3/agregados"
TIMEOUT_S = 30


@retry(
    reraise=True,
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=1, min=2, max=30),
    retry=retry_if_exception_type((requests.ConnectionError, requests.Timeout, requests.HTTPError)),
)
def _get(url: str, params: dict | None = None) -> Any:
    resp = requests.get(url, params=params, timeout=TIMEOUT_S)
    if resp.status_code >= 500 or resp.status_code == 429:
        resp.raise_for_status()  # elegível a retry
    if resp.status_code >= 400:
        logger.error("Erro não recuperável %s: %s", resp.status_code, resp.text[:500])
        resp.raise_for_status()
    return resp.json()


def fetch_agregado(
    agregado_id: str,
    variaveis: list[str],
    periodo: str,
    localidades_nivel: str = "N1",
    localidades_ids: str = "all",
) -> list[dict]:
    """
    Busca valores de um agregado SIDRA.
    Ex: /agregados/1712/periodos/2023/variaveis/93|94?localidades=N1[all]
    """
    variaveis_path = "|".join(variaveis)
    url = f"{BASE_URL}/{agregado_id}/periodos/{periodo}/variaveis/{variaveis_path}"
    params = {"localidades": f"{localidades_nivel}[{localidades_ids}]"}

    logger.info("GET %s params=%s", url, params)
    data = _get(url, params=params)

    if not data:
        raise ValueError(f"Payload vazio: agregado={agregado_id} periodo={periodo}")

    return data


def fetch_metadados(agregado_id: str) -> dict:
    """Metadados do agregado (útil para validar schema antes da carga)."""
    return _get(f"{BASE_URL}/{agregado_id}/metadados")