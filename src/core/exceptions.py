"""Exceções customizadas do pipeline de dados."""

from typing import Optional


class PipelineError(Exception):
    """Exceção base para erros do pipeline."""


class ConfigurationError(PipelineError):
    """Erro de configuração ou variável de ambiente obrigatória ausente."""


class APIRequestError(PipelineError):
    """Erro em requisições HTTP a APIs externas."""

    def __init__(
        self,
        message: str,
        url: str,
        status_code: Optional[int] = None,
    ) -> None:
        self.url = url
        self.status_code = status_code
        super().__init__(f"{message} (status={status_code}, url={url})")


class RateLimitExceededError(APIRequestError):
    """Erro lançado quando o limite de requisições (HTTP 429) excede as retentativas."""


class DataQualityError(PipelineError):
    """Erro lançado quando validações críticas de Data Quality falham."""


class StorageError(PipelineError):
    """Erro em operações de leitura ou persistência de dados."""