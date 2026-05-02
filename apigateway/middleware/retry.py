import asyncio
import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import (
    Any,
    Awaitable,
    Callable,
    FrozenSet,
    List,
    Optional,
    Set,
    Type,
)
from aiohttp import web

from apigateway.middleware.base import (
    BaseMiddleware,
    GatewayContext,
    MiddlewareType,
    NextHandler,
    Request,
    Response,
)
from apigateway.config.schema import RetryConfig, RetryBackoffAlgorithm

logger = logging.getLogger(__name__)

SAFE_METHODS: FrozenSet[str] = frozenset({"GET", "HEAD", "OPTIONS", "TRACE"})

IDEMPOTENT_METHODS: FrozenSet[str] = frozenset({"GET", "HEAD", "PUT", "DELETE", "OPTIONS", "TRACE"})

NON_RETRYABLE_EXCEPTIONS: FrozenSet[type] = frozenset()


@dataclass
class RetryMetrics:
    total_requests: int = 0
    retry_attempts: int = 0
    successful_retries: int = 0
    failed_retries: int = 0
    last_attempt_time: Optional[float] = None


class BackoffStrategy(ABC):
    @abstractmethod
    def get_delay(self, attempt: int) -> float:
        pass

    @property
    @abstractmethod
    def max_delay(self) -> float:
        pass


class FixedBackoff(BackoffStrategy):
    def __init__(self, delay_seconds: float, max_delay_seconds: float = 5.0):
        self._delay = delay_seconds
        self._max_delay = max_delay_seconds

    def get_delay(self, attempt: int) -> float:
        return min(self._delay, self._max_delay)

    @property
    def max_delay(self) -> float:
        return self._max_delay


class ExponentialBackoff(BackoffStrategy):
    def __init__(self, initial_delay_seconds: float, max_delay_seconds: float = 5.0, multiplier: float = 2.0):
        self._initial_delay = initial_delay_seconds
        self._max_delay = max_delay_seconds
        self._multiplier = multiplier

    def get_delay(self, attempt: int) -> float:
        if attempt <= 0:
            return 0.0
        delay = self._initial_delay * (self._multiplier ** (attempt - 1))
        return min(delay, self._max_delay)

    @property
    def max_delay(self) -> float:
        return self._max_delay


class LinearBackoff(BackoffStrategy):
    def __init__(self, initial_delay_seconds: float, max_delay_seconds: float = 5.0, increment_seconds: float = 0.1):
        self._initial_delay = initial_delay_seconds
        self._max_delay = max_delay_seconds
        self._increment = increment_seconds

    def get_delay(self, attempt: int) -> float:
        if attempt <= 0:
            return 0.0
        delay = self._initial_delay + self._increment * (attempt - 1)
        return min(delay, self._max_delay)

    @property
    def max_delay(self) -> float:
        return self._max_delay


class RetryPolicy:
    def __init__(self, config: RetryConfig):
        self._config = config
        self._metrics = RetryMetrics()
        self._backoff_strategy = self._create_backoff_strategy(config)

    @property
    def metrics(self) -> RetryMetrics:
        return self._metrics

    @property
    def config(self) -> RetryConfig:
        return self._config

    def update_config(self, config: RetryConfig):
        self._config = config
        self._backoff_strategy = self._create_backoff_strategy(config)

    def _create_backoff_strategy(self, config: RetryConfig) -> BackoffStrategy:
        if config.backoff_algorithm == RetryBackoffAlgorithm.FIXED:
            return FixedBackoff(
                delay_seconds=config.initial_delay_seconds,
                max_delay_seconds=config.max_delay_seconds,
            )
        elif config.backoff_algorithm == RetryBackoffAlgorithm.EXPONENTIAL:
            return ExponentialBackoff(
                initial_delay_seconds=config.initial_delay_seconds,
                max_delay_seconds=config.max_delay_seconds,
            )
        elif config.backoff_algorithm == RetryBackoffAlgorithm.LINEAR:
            return LinearBackoff(
                initial_delay_seconds=config.initial_delay_seconds,
                max_delay_seconds=config.max_delay_seconds,
            )
        else:
            return ExponentialBackoff(
                initial_delay_seconds=config.initial_delay_seconds,
                max_delay_seconds=config.max_delay_seconds,
            )

    def should_retry(
        self,
        attempt: int,
        response: Optional[Response],
        exception: Optional[Exception],
        method: str,
    ) -> bool:
        if attempt >= self._config.max_attempts:
            return False

        method_upper = method.upper()
        
        if method_upper not in self._config.retryable_methods:
            logger.debug(
                f"Method {method} not in retryable methods {self._config.retryable_methods}, skipping retry"
            )
            return False

        is_idempotent = method_upper in IDEMPOTENT_METHODS
        is_safe = method_upper in SAFE_METHODS

        if response is not None:
            can_retry_status = response.status in self._config.retryable_status_codes
            
            if not is_idempotent and not is_safe:
                if 400 <= response.status < 500:
                    logger.debug(
                        f"Non-idempotent method {method} got client error {response.status}, not retrying"
                    )
                    return False
            
            return can_retry_status

        if exception is not None:
            if not is_safe:
                if not is_idempotent:
                    logger.warning(
                        f"Non-idempotent method {method} failed with exception, "
                        f"not retrying to avoid data duplication: {type(exception).__name__}"
                    )
                    return False
                
                logger.warning(
                    f"Idempotent but non-safe method {method} failed with exception, "
                    f"retrying with caution: {type(exception).__name__}"
                )
            
            return True

        return False

    async def wait(self, attempt: int):
        delay = self._backoff_strategy.get_delay(attempt)
        if delay > 0:
            await asyncio.sleep(delay)

    def record_attempt(self, success: bool):
        self._metrics.retry_attempts += 1
        self._metrics.last_attempt_time = time.time()
        if success:
            self._metrics.successful_retries += 1
        else:
            self._metrics.failed_retries += 1

    def record_request(self):
        self._metrics.total_requests += 1


class RetryMiddleware(BaseMiddleware):
    def __init__(self, config: Optional[RetryConfig] = None):
        super().__init__(name="retry", middleware_type=MiddlewareType.AROUND)
        self._config = config or RetryConfig()
        self._retry_policy = RetryPolicy(self._config)
        self.enabled = self._config.enabled

    def update_config(self, config: RetryConfig):
        self._config = config
        self.enabled = config.enabled
        self._retry_policy.update_config(config)

    @property
    def retry_policy(self) -> RetryPolicy:
        return self._retry_policy

    async def __call__(
        self,
        request: Request,
        handler: NextHandler,
        context: GatewayContext,
    ) -> Response:
        if not self.enabled:
            return await handler(request)

        self._retry_policy.record_request()
        
        method = request.method
        last_exception: Optional[Exception] = None
        last_response: Optional[Response] = None
        attempt = 0

        while True:
            try:
                attempt += 1
                logger.debug(f"Retry attempt {attempt} for {method} {request.path}")
                
                response = await handler(request)
                last_response = response

                if not self._retry_policy.should_retry(
                    attempt=attempt,
                    response=response,
                    exception=None,
                    method=method,
                ):
                    if attempt > 1:
                        self._retry_policy.record_attempt(success=True)
                    return response
                
                self._retry_policy.record_attempt(success=False)
                logger.warning(f"Retry attempt {attempt} failed with status {response.status}")
                
            except Exception as e:
                last_exception = e
                self._retry_policy.record_attempt(success=False)
                logger.error(f"Retry attempt {attempt} failed with exception: {e}")

                if not self._retry_policy.should_retry(
                    attempt=attempt,
                    response=None,
                    exception=e,
                    method=method,
                ):
                    raise

            if attempt >= self._config.max_attempts:
                logger.error(f"Max retry attempts ({self._config.max_attempts}) reached for {method} {request.path}")
                if last_response is not None:
                    return last_response
                if last_exception is not None:
                    raise last_exception
                return web.Response(
                    status=503,
                    text="Service Unavailable - Max Retries Exceeded",
                    content_type="text/plain"
                )

            await self._retry_policy.wait(attempt)
