"""Extrator de Localidades, População e IPCA Regionalizado do IBGE."""

from datetime import datetime
from typing import Any, Dict, List

from src.core.exceptions import APIRequestError
from src.core.http_client import ResilientHTTPClient
from src.extractors.base import BaseExtractor


class IBGEExtractor(BaseExtractor):
    """Extrai localidades, população por UF e IPCA regional/nacional (Tabela 7060)."""

    source_name = "ibge"
    LOCALIDADES_URL = "https://servicodados.ibge.gov.br/api/v1/localidades/municipios"
    POPULACAO_UF_URL = (
        "https://servicodados.ibge.gov.br/api/v3/agregados/4714"
        "/periodos/2022/variaveis/93"
    )
    IPCA_BASE_URL = "https://servicodados.ibge.gov.br/api/v3/agregados/7060/periodos"
    MAX_PERIODS_PER_REQUEST = 12

    def __init__(
        self,
        http_client: ResilientHTTPClient,
        data_inicio: str,
        data_fim: str,
    ) -> None:
        super().__init__(http_client=http_client)
        self._data_inicio = data_inicio
        self._data_fim = data_fim

    @staticmethod
    def build_year_month_periods(data_inicio: str, data_fim: str) -> List[str]:
        """Gera lista de períodos YYYYMM entre data_inicio e data_fim (DD/MM/YYYY)."""
        start = datetime.strptime(data_inicio, "%d/%m/%Y")
        end = datetime.strptime(data_fim, "%d/%m/%Y")

        periods: List[str] = []
        year, month = start.year, start.month
        while (year, month) <= (end.year, end.month):
            periods.append(f"{year}{month:02d}")
            month += 1
            if month > 12:
                month = 1
                year += 1
        return periods

    @staticmethod
    def _ensure_list_payload(payload: Any, url: str) -> List[Dict[str, Any]]:
        if not isinstance(payload, list):
            raise APIRequestError(
                message=f"Payload inesperado do IBGE (esperado list, recebido {type(payload).__name__})",
                url=url,
                status_code=200,
            )
        return payload

    def extract_localidades(self) -> List[Dict[str, Any]]:
        """Extrai todos os municípios com hierarquia completa (Microrregião -> UF -> Região)."""
        self._logger.info("Extraindo localidades (municípios) do IBGE...")
        payload = self._http_client.get_json(url=self.LOCALIDADES_URL)
        return self._ensure_list_payload(payload, self.LOCALIDADES_URL)

    def extract_populacao_uf(self) -> List[Dict[str, Any]]:
        """Extrai população residente por UF (Censo 2022 - Tabela 4714)."""
        self._logger.info("Extraindo população residente por UF (IBGE SIDRA 4714)...")
        payload = self._http_client.get_json(
            url=self.POPULACAO_UF_URL,
            params={"localidades": "N3[all]"},
        )
        return self._ensure_list_payload(payload, self.POPULACAO_UF_URL)

    def extract_ipca_regional(self) -> List[Dict[str, Any]]:
        """Extrai variação mensal do IPCA para Brasil (N1), RMs (N7) e Capitais (N6)."""
        periods = self.build_year_month_periods(self._data_inicio, self._data_fim)
        aggregated: List[Dict[str, Any]] = []

        for idx in range(0, len(periods), self.MAX_PERIODS_PER_REQUEST):
            chunk = periods[idx : idx + self.MAX_PERIODS_PER_REQUEST]
            periods_param = "|".join(chunk)
            url = f"{self.IPCA_BASE_URL}/{periods_param}/variaveis/63"
            self._logger.info(
                "Extraindo IPCA Regional/Nacional (IBGE 7060) | períodos=%s",
                periods_param,
            )
            payload = self._http_client.get_json(
                url=url,
                params={
                    "localidades": "N1[all]|N7[all]|N6[all]",
                    "classificacao": "315[7169]",
                },
            )
            aggregated.extend(self._ensure_list_payload(payload, url))

        return aggregated

    def extract(self) -> Dict[str, List[Dict[str, Any]]]:
        """Executa todas as extrações do domínio IBGE."""
        return {
            "localidades": self.extract_localidades(),
            "populacao_uf": self.extract_populacao_uf(),
            "ipca_regional": self.extract_ipca_regional(),
        }
