"""Extrator da série histórica do Dólar PTAX (venda) via API SGS do Banco Central."""

from typing import Any, Dict, List

from src.core.exceptions import APIRequestError
from src.core.http_client import ResilientHTTPClient
from src.extractors.base import BaseExtractor


class BCBDolarExtractor(BaseExtractor):
    """Extrai cotações diárias do Dólar PTAX (Série SGS 1) para o período informado."""

    source_name = "bcb_dolar_ptax"
    BASE_URL = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.1/dados"

    def __init__(
        self,
        http_client: ResilientHTTPClient,
        data_inicio: str,
        data_fim: str,
    ) -> None:
        super().__init__(http_client=http_client)
        self._data_inicio = data_inicio
        self._data_fim = data_fim

    def extract(self) -> List[Dict[str, Any]]:
        """Retorna a lista de cotações diárias no período."""
        self._logger.info(
            "Extraindo Dólar PTAX (BCB SGS 1) | período=%s..%s",
            self._data_inicio,
            self._data_fim,
        )
        payload = self._http_client.get_json(
            url=self.BASE_URL,
            params={
                "formato": "json",
                "dataInicial": self._data_inicio,
                "dataFinal": self._data_fim,
            },
        )
        if not isinstance(payload, list):
            raise APIRequestError(
                message=f"Payload inesperado do BCB SGS (esperado list, recebido {type(payload).__name__})",
                url=self.BASE_URL,
                status_code=200,
            )
        self._logger.info("Total de cotações PTAX extraídas: %d", len(payload))
        return payload
