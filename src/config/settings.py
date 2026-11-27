"""Carregamento seguro de configurações via variáveis de ambiente (.env / os.getenv)."""

from dataclasses import dataclass, field
from datetime import datetime
import os
from pathlib import Path

from dotenv import load_dotenv

from src.core.exceptions import ConfigurationError


def _parse_br_date(value: str, env_name: str) -> datetime:
    """Valida e converte uma data no formato DD/MM/YYYY."""
    try:
        return datetime.strptime(value, "%d/%m/%Y")
    except ValueError as exc:
        raise ConfigurationError(
            f"Variável {env_name} inválida: '{value}'. Use o formato DD/MM/YYYY."
        ) from exc


def _parse_positive_int(raw_value: str, env_name: str, allow_zero: bool = False) -> int:
    """Valida inteiros de configuração (positivos ou não negativos)."""
    try:
        parsed = int(raw_value)
    except ValueError as exc:
        raise ConfigurationError(
            f"Variável {env_name} deve ser um inteiro válido (valor='{raw_value}')."
        ) from exc
    min_allowed = 0 if allow_zero else 1
    if parsed < min_allowed:
        raise ConfigurationError(
            f"Variável {env_name} deve ser >= {min_allowed} (valor={parsed})."
        )
    return parsed


def _parse_positive_float(raw_value: str, env_name: str) -> float:
    """Valida floats estritamente positivos de configuração."""
    try:
        parsed = float(raw_value)
    except ValueError as exc:
        raise ConfigurationError(
            f"Variável {env_name} deve ser um número válido (valor='{raw_value}')."
        ) from exc
    if parsed <= 0:
        raise ConfigurationError(
            f"Variável {env_name} deve ser > 0 (valor={parsed})."
        )
    return parsed


@dataclass(frozen=True)
class HTTPConfig:
    """Parâmetros de resiliência e controle de taxa para chamadas HTTP."""

    timeout_seconds: int = 30
    max_retries: int = 4
    backoff_factor: float = 1.5
    transparencia_rate_limit_per_min: int = 60


@dataclass(frozen=True)
class DatabricksConfig:
    """Parâmetros do Unity Catalog (usados quando EXECUTION_ENV=databricks)."""

    catalog: str = "workspace"
    schema_landing: str = "landing"
    schema_bronze: str = "bronze"
    schema_silver: str = "silver"
    schema_gold: str = "gold"


@dataclass(frozen=True)
class PipelineSettings:
    """Configuração central imutável do pipeline."""

    transparencia_api_key: str = field(repr=False)
    data_inicio: str = "01/01/2025"
    data_fim: str = "31/03/2025"
    max_paginas_convenios: int = 10
    execution_env: str = "local"
    output_dir: Path = Path("output")
    local_data_dir: Path = Path("data")
    http: HTTPConfig = field(default_factory=HTTPConfig)
    databricks: DatabricksConfig = field(default_factory=DatabricksConfig)

    @classmethod
    def from_env(
        cls,
        env_file: str | Path | None = None,
        require_api_key: bool = True,
    ) -> "PipelineSettings":
        """Carrega e valida as configurações a partir das variáveis de ambiente."""
        load_dotenv(dotenv_path=env_file, override=False)

        api_key = os.getenv("TRANSPARENCIA_API_KEY", "").strip()
        if require_api_key and (not api_key or api_key == "sua_chave_aqui"):
            raise ConfigurationError(
                "Variável TRANSPARENCIA_API_KEY não configurada. "
                "Defina a chave no arquivo .env ou no ambiente de execução."
            )

        execution_env = os.getenv("EXECUTION_ENV", "local").strip().lower()
        if execution_env not in {"local", "databricks"}:
            raise ConfigurationError(
                f"EXECUTION_ENV inválido: '{execution_env}'. Use 'local' ou 'databricks'."
            )

        data_inicio = os.getenv("DATA_INICIO", "01/01/2025").strip()
        data_fim = os.getenv("DATA_FIM", "31/03/2025").strip()
        dt_inicio = _parse_br_date(data_inicio, "DATA_INICIO")
        dt_fim = _parse_br_date(data_fim, "DATA_FIM")
        if dt_inicio > dt_fim:
            raise ConfigurationError(
                f"Janela temporal inválida: DATA_INICIO ({data_inicio}) > DATA_FIM ({data_fim})."
            )

        http_cfg = HTTPConfig(
            timeout_seconds=_parse_positive_int(
                os.getenv("HTTP_TIMEOUT_SECONDS", "30"), "HTTP_TIMEOUT_SECONDS"
            ),
            max_retries=_parse_positive_int(
                os.getenv("HTTP_MAX_RETRIES", "4"), "HTTP_MAX_RETRIES", allow_zero=True
            ),
            backoff_factor=_parse_positive_float(
                os.getenv("HTTP_BACKOFF_FACTOR", "1.5"), "HTTP_BACKOFF_FACTOR"
            ),
            transparencia_rate_limit_per_min=_parse_positive_int(
                os.getenv("TRANSPARENCIA_RATE_LIMIT_PER_MIN", "60"),
                "TRANSPARENCIA_RATE_LIMIT_PER_MIN",
            ),
        )

        databricks_cfg = DatabricksConfig(
            catalog=os.getenv("DATABRICKS_CATALOG", "workspace"),
            schema_landing=os.getenv("DATABRICKS_SCHEMA_LANDING", "landing"),
            schema_bronze=os.getenv("DATABRICKS_SCHEMA_BRONZE", "bronze"),
            schema_silver=os.getenv("DATABRICKS_SCHEMA_SILVER", "silver"),
            schema_gold=os.getenv("DATABRICKS_SCHEMA_GOLD", "gold"),
        )

        return cls(
            transparencia_api_key=api_key,
            data_inicio=data_inicio,
            data_fim=data_fim,
            max_paginas_convenios=_parse_positive_int(
                os.getenv("MAX_PAGINAS_CONVENIOS", "10"), "MAX_PAGINAS_CONVENIOS"
            ),
            execution_env=execution_env,
            output_dir=Path(os.getenv("OUTPUT_DIR", "output")),
            local_data_dir=Path(os.getenv("LOCAL_DATA_DIR", "data")),
            http=http_cfg,
            databricks=databricks_cfg,
        )