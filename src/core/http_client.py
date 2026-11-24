"""Cliente HTTP resiliente com rate-limiting, retry e backoff exponencial."""

from threading import Lock
import time
from typing import Any, Callable, Dict, Optional, Set

import requests

from src.core.exceptions import APIRequestError, RateLimitExceededError
from src.core.logger import get_logger

RETRYABLE_STATUS_CODES: Set[int] = {408, 429, 500, 502, 503, 504}


class RateLimiter:
    """Controla a taxa máxima de requisições por minuto (thread-safe)."""

    def __init__(
        self,
        calls_per_minute: int,
        time_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if calls_per_minute <= 0:
            raise ValueError("calls_per_minute deve ser maior que zero.")
        self._min_interval: float = 60.0 / float(calls_per_minute)
        self._time_fn = time_fn
        self._sleep_fn = sleep_fn
        self._last_call: Optional[float] = None
        self._lock = Lock()

    def acquire(self) -> None:
        """Aguarda o intervalo mínimo necessário antes de liberar a próxima requisição."""
        with self._lock:
            now = self._time_fn()
            if self._last_call is not None:
                elapsed = now - self._last_call
                wait_time = self._min_interval - elapsed
                if wait_time > 0:
                    self._sleep_fn(wait_time)
            self._last_call = self._time_fn()


class ResilientHTTPClient:
    """Cliente HTTP desacoplado com rate-limiting, retentativas e tratamento de erros."""

    def __init__(
        self,
        timeout_seconds: int = 30,
        max_retries: int = 4,
        backoff_factor: float = 1.5,
        rate_limiter: Optional[RateLimiter] = None,
        session: Optional[requests.Session] = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.rate_limiter = rate_limiter
        self._session = session or requests.Session()
        self._sleep_fn = sleep_fn
        self._logger = get_logger(self.__class__.__name__)

    def _compute_wait_time(
        self,
        attempt: int,
        retry_after_header: Optional[str] = None,
    ) -> float:
        """Calcula o tempo de espera respeitando Retry-After ou backoff exponencial."""
        if retry_after_header:
            try:
                parsed = float(retry_after_header)
                if parsed > 0:
                    return parsed
            except ValueError:
                pass
        return self.backoff_factor * (2**attempt)

    def get_json(
        self,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Any:
        """Executa GET com resiliência e retorna o payload JSON decodificado."""
        last_exception: Optional[Exception] = None

        for attempt in range(self.max_retries + 1):
            if self.rate_limiter is not None:
                self.rate_limiter.acquire()

            try:
                response = self._session.get(
                    url=url,
                    params=params,
                    headers=headers,
                    timeout=self.timeout_seconds,
                )

                if response.status_code == 200:
                    try:
                        return response.json()
                    except ValueError as exc:
                        raise APIRequestError(
                            message="Resposta recebida não é um JSON válido",
                            url=url,
                            status_code=response.status_code,
                        ) from exc

                if response.status_code in RETRYABLE_STATUS_CODES:
                    if attempt < self.max_retries:
                        wait_time = self._compute_wait_time(
                            attempt=attempt,
                            retry_after_header=response.headers.get("Retry-After"),
                        )
                        self._logger.warning(
                            "HTTP %s em %s (tentativa %d/%d). Aguardando %.2fs...",
                            response.status_code,
                            url,
                            attempt + 1,
                            self.max_retries + 1,
                            wait_time,
                        )
                        self._sleep_fn(wait_time)
                        continue

                    if response.status_code == 429:
                        raise RateLimitExceededError(
                            message="Limite de requisições excedido após retentativas",
                            url=url,
                            status_code=429,
                        )
                    raise APIRequestError(
                        message="Falha transitória persistente na API",
                        url=url,
                        status_code=response.status_code,
                    )

                raise APIRequestError(
                    message=f"Erro HTTP não recuperável: {response.text[:200]}",
                    url=url,
                    status_code=response.status_code,
                )

            except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as exc:
                last_exception = exc
                if attempt < self.max_retries:
                    wait_time = self._compute_wait_time(attempt=attempt)
                    self._logger.warning(
                        "Erro de rede (%s) em %s (tentativa %d/%d). Aguardando %.2fs...",
                        type(exc).__name__,
                        url,
                        attempt + 1,
                        self.max_retries + 1,
                        wait_time,
                    )
                    self._sleep_fn(wait_time)
                    continue
                raise APIRequestError(
                    message=f"Falha de rede após {self.max_retries + 1} tentativas: {exc}",
                    url=url,
                    status_code=None,
                ) from last_exception

        raise APIRequestError(
            message="Falha inesperada ao executar requisição HTTP",
            url=url,
            status_code=None,
        )

    def close(self) -> None:
        """Fecha a sessão HTTP subjacente."""
        self._session.close()