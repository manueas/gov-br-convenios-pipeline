"""Extrator de Convênios Federais do Portal da Transparência (CGU)."""

import calendar
from datetime import datetime
from typing import Any, Dict, List, Tuple

from src.core.http_client import ResilientHTTPClient
from src.extractors.base import BaseExtractor


class TransparenciaConveniosExtractor(BaseExtractor):
    """Extrai convênios federais paginados, fatiando o período em janelas de até 1 mês."""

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

    @staticmethod
    def build_monthly_windows(data_inicio: str, data_fim: str) -> List[Tuple[str, str]]:
        """Divide um intervalo DD/MM/YYYY em janelas mensais (limite da API CGU)."""
        start = datetime.strptime(data_inicio, "%d/%m/%Y")
        end = datetime.strptime(data_fim, "%d/%m/%Y")
        if start > end:
            raise ValueError(
                f"data_inicio ({data_inicio}) não pode ser posterior a data_fim ({data_fim})."
            )
        windows: List[Tuple[str, str]] = []

        curr = start
        while curr <= end:
            last_day = calendar.monthrange(curr.year, curr.month)[1]
            month_end = datetime(curr.year, curr.month, last_day)
            window_end = min(month_end, end)
            windows.append((curr.strftime("%d/%m/%Y"), window_end.strftime("%d/%m/%Y")))

            if curr.month == 12:
                curr = datetime(curr.year + 1, 1, 1)
            else:
                curr = datetime(curr.year, curr.month + 1, 1)

        return windows

    def extract(self) -> List[Dict[str, Any]]:
        """Percorre as janelas mensais e páginas da API até max_pages ou página vazia."""
        headers = {
            "chave-api-dados": self._api_key,
            "Accept": "application/json",
        }
        records: List[Dict[str, Any]] = []
        windows = self.build_monthly_windows(self._data_inicio, self._data_fim)

        for win_start, win_end in windows:
            hit_page_limit = True
            for page in range(1, self._max_pages + 1):
                params = {
                    "dataInicial": win_start,
                    "dataFinal": win_end,
                    "pagina": page,
                }
                self._logger.info(
                    "Extraindo Convênios CGU | janela=%s..%s | página=%d/%d",
                    win_start,
                    win_end,
                    page,
                    self._max_pages,
                )
                payload = self._http_client.get_json(
                    url=self.BASE_URL,
                    params=params,
                    headers=headers,
                )

                if not isinstance(payload, list) or len(payload) == 0:
                    hit_page_limit = False
                    self._logger.info(
                        "Fim da paginação na janela %s..%s (página %d).",
                        win_start,
                        win_end,
                        page,
                    )
                    break

                records.extend(payload)

            if hit_page_limit:
                self._logger.warning(
                    "Janela %s..%s atingiu o limite MAX_PAGINAS_CONVENIOS=%d; "
                    "pode haver páginas adicionais não coletadas.",
                    win_start,
                    win_end,
                    self._max_pages,
                )

        self._logger.info("Total de convênios extraídos: %d", len(records))
        return records
