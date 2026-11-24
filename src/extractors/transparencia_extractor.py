"""Extrator de Convênios Federais do Portal da Transparência (CGU)."""

from typing import Any, Dict, List

from src.core.http_client import ResilientHTTPClient
from src.extractors.base import BaseExtractor


class TransparenciaConveniosExtractor(BaseExtractor):
    """Extrai convênios federais paginados por janela de data inicial e final."""

    source_name = "transparencia_convenios"
    BASE_URL = "https://api.portaldatransparencia.gov.br/api-de-dados/convenios"

    def __init__(
        self,
        http_client: ResilientHTTPClient,
        api_key: str,
        data_inicio: str,
        data_fim: str,
        max_pages: int = 10,
    ) -> None:
        super().__init__(http_client=http_client)
        self._api_key = api_key
        self._data_inicio = data_inicio
        self._data_fim = data_fim
        self._max_pages = max_pages

    def extract(self) -> List[Dict[str, Any]]:
        """Percorre as páginas da API até atingir max_pages ou página vazia."""
        headers = {
            "chave-api-dados": self._api_key,
            "Accept": "application/json",
        }
        records: List[Dict[str, Any]] = []

        for page in range(1, self._max_pages + 1):
            params = {
                "dataInicial": self._data_inicio,
                "dataFinal": self._data_fim,
                "pagina": page,
            }
            self._logger.info(
                "Extraindo Convênios CGU | período=%s..%s | página=%d/%d",
                self._data_inicio,
                self._data_fim,
                page,
                self._max_pages,
            )
            payload = self._http_client.get_json(
                url=self.BASE_URL,
                params=params,
                headers=headers,
            )

            if not isinstance(payload, list) or len(payload) == 0:
                self._logger.info("Fim da paginação na página %d.", page)
                break

            records.extend(payload)

        self._logger.info("Total de convênios extraídos: %d", len(records))
        return records
