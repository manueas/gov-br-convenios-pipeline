"""Classe base abstrata para extratores de APIs externas."""

from abc import ABC, abstractmethod
from typing import Any

from src.core.http_client import ResilientHTTPClient
from src.core.logger import get_logger


class BaseExtractor(ABC):
    """Contrato comum para todos os extratores do pipeline."""

    source_name: str = "base"

    def __init__(self, http_client: ResilientHTTPClient) -> None:
        self._http_client = http_client
        self._logger = get_logger(self.__class__.__name__)

    @abstractmethod
    def extract(self) -> Any:
        """Executa a extração da fonte e retorna os dados brutos (JSON)."""
