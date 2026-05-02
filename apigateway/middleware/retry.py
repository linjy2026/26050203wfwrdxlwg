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
        self._start_time: Optional[float] = None
        self._total_elapsed: float = 0.0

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

    def start_retry_cycle(self):
        self._start_time = time.time()
        self._total_elapsed = 0.0

    def _calculate_max_total_time(self) -> float:
        max_attempts = self._config.max_attempts
        initial_delay = self._config.initial_delay_seconds
        max_delay = self._config.max_delay_seconds
        
        if self._config.backoff_algorithm == RetryBackoffAlgorithm.EXPONENTIAL:
            total_delay = 0.0
            current_delay = initial_delay
            for i in range(max_attempts - 1):
                total_delay += min(current_delay, max_delay)
                current_delay *= 2.0
            return total_delay + (max_attempts * 30.0)
        elif self._config.backoff_algorithm == RetryBackoffAlgorithm.LINEAR:
            total_delay = 0.0
            for i in range(max_attempts - 1):
                total_delay += min(initial_delay + i * 0.1, max_delay)
            return total_delay + (max_attempts * 30.0)
        else:
            return (max_attempts - 1) * min(initial_delay, max_delay) + (max_attempts * 30.0)

    def _check_total_timeout(self, attempt: int) -> bool:
        if self._start_time is None:
            return True
        
        elapsed = time.time() - self._start_time
        max_total_time = self._calculate_max_total_time()
        
        if elapsed >= max_total_time:
            logger.warning(
                f"Total retry time ({elapsed:.2f}s) exceeded maximum ({max_total_time:.2f}s), "
                f"stopping retries at attempt {attempt}"
            )
            return False
        
        return True

    def should_retry(
        self,
        attempt: int,
        response: Optional[Response],
        exception: Optional[Exception],
        method: str,
    ) -> bool:
        if attempt >= self._config.max_attempts:
            logger.debug(f"Max attempts ({self._config.max_attempts}) reached, stopping retries")
            return False

        if not self._check_total_timeout(attempt):
            return False

        method_upper = method.upper()
        
        if method_upper not in self._config.retryable_methods:
            logger.debug(
                f"Method {method} not in retryable methods {self._config.retryable_methods}, skipping retry"
            )
            return False

        is_idempotent = method_upper in IDEMPOTENT_METHODS
        is_safe = method_upper in SAFE_METHODS

        if exception is not None:
            if isinstance(exception, asyncio.TimeoutError):
                logger.warning(
                    f"Timeout error on attempt {attempt}, "
                    f"checking if should retry: method={method}, is_idempotent={is_idempotent}"
                )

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
            logger.debug(f"Waiting {delay:.2f}s before retry attempt {attempt + 1}")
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

        request_policy = RetryPolicy(self._config)
        request_policy.record_request()
        request_policy.start_retry_cycle()
        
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

                if not request_policy.should_retry(
                    attempt=attempt,
                    response=response,
                    exception=None,
                    method=method,
                ):
                    if attempt > 1:
                        request_policy.record_attempt(success=True)
                        self._retry_policy.record_attempt(success=True)
                    return response
                
                request_policy.record_attempt(success=False)
                self._retry_policy.record_attempt(success=False)
                logger.warning(f"Retry attempt {attempt} failed with status {response.status}")
                
            except Exception as e:
                last_exception = e
                request_policy.record_attempt(success=False)
                self._retry_policy.record_attempt(success=False)
                logger.error(f"Retry attempt {attempt} failed with exception: {e}")

                if not request_policy.should_retry(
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

            await request_policy.wait(attempt)
