import asyncio
import logging
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Set
from aiohttp import web

from apigateway.middleware.base import (
    BaseMiddleware,
    GatewayContext,
    MiddlewareType,
    NextHandler,
    Request,
    Response,
)
from apigateway.config.schema import CircuitBreakerConfig

logger = logging.getLogger(__name__)


class CircuitState(Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class CircuitMetrics:
    total_requests: int = 0
    success_requests: int = 0
    failure_requests: int = 0
    slow_requests: int = 0
    window_start_time: float = field(default_factory=time.time)

    def reset(self):
        self.total_requests = 0
        self.success_requests = 0
        self.failure_requests = 0
        self.slow_requests = 0
        self.window_start_time = time.time()

    @property
    def error_percentage(self) -> float:
        if self.total_requests == 0:
            return 0.0
        return (self.failure_requests / self.total_requests) * 100.0


class CircuitBreaker:
    def __init__(self, config: CircuitBreakerConfig, name: str = "default"):
        self._name = name
        self._config = config
        self._state = CircuitState.CLOSED
        self._metrics = CircuitMetrics()
        self._open_time: Optional[float] = None
        self._half_open_permissions: int = 0
        self._half_open_successes: int = 0
        self._half_open_failures: int = 0
        self._half_open_total: int = 0
        self._lock = asyncio.Lock()

    @property
    def name(self) -> str:
        return self._name

    @property
    def state(self) -> CircuitState:
        return self._state

    @property
    def metrics(self) -> CircuitMetrics:
        return self._metrics

    def update_config(self, config: CircuitBreakerConfig):
        self._config = config

    async def can_execute(self) -> bool:
        async with self._lock:
            if self._state == CircuitState.CLOSED:
                return True
            
            if self._state == CircuitState.OPEN:
                if self._open_time is None:
                    self._open_time = time.time()
                
                elapsed = time.time() - self._open_time
                if elapsed >= self._config.sleep_window_seconds:
                    self._state = CircuitState.HALF_OPEN
                    self._half_open_permissions = self._config.half_open_max_requests
                    self._half_open_successes = 0
                    self._half_open_failures = 0
                    self._half_open_total = self._config.half_open_max_requests
                    logger.info(f"Circuit '{self._name}' transitioning from OPEN to HALF_OPEN")
                    return True
                return False
            
            if self._state == CircuitState.HALF_OPEN:
                if self._half_open_permissions > 0:
                    self._half_open_permissions -= 1
                    return True
                return False
            
            return True

    async def record_success(self):
        async with self._lock:
            self._metrics.success_requests += 1
            self._metrics.total_requests += 1
            
            if self._state == CircuitState.HALF_OPEN:
                self._half_open_successes += 1
                
                total_completed = self._half_open_successes + self._half_open_failures
                
                if total_completed >= self._half_open_total:
                    if self._half_open_failures == 0:
                        self._state = CircuitState.CLOSED
                        self._metrics.reset()
                        self._open_time = None
                        self._half_open_permissions = 0
                        self._half_open_successes = 0
                        self._half_open_failures = 0
                        self._half_open_total = 0
                        logger.info(f"Circuit '{self._name}' transitioning from HALF_OPEN to CLOSED (all {total_completed} probes successful)")
                    else:
                        self._state = CircuitState.OPEN
                        self._open_time = time.time()
                        logger.warning(
                            f"Circuit '{self._name}' transitioning from HALF_OPEN to OPEN "
                            f"({self._half_open_failures}/{total_completed} probes failed)"
                        )

    async def record_failure(self, status_code: int):
        async with self._lock:
            self._metrics.failure_requests += 1
            self._metrics.total_requests += 1
            
            if self._state == CircuitState.CLOSED:
                if self._metrics.total_requests >= self._config.request_volume_threshold:
                    if self._metrics.error_percentage >= self._config.error_threshold_percentage:
                        self._state = CircuitState.OPEN
                        self._open_time = time.time()
                        logger.warning(
                            f"Circuit '{self._name}' transitioning from CLOSED to OPEN. "
                            f"Error rate: {self._metrics.error_percentage:.1f}%, "
                            f"Threshold: {self._config.error_threshold_percentage}%"
                        )
            
            elif self._state == CircuitState.HALF_OPEN:
                self._half_open_failures += 1
                
                total_completed = self._half_open_successes + self._half_open_failures
                
                self._state = CircuitState.OPEN
                self._open_time = time.time()
                logger.warning(
                    f"Circuit '{self._name}' transitioning from HALF_OPEN to OPEN "
                    f"(failure detected at probe {total_completed}/{self._half_open_total})"
                )

    def is_failure_status(self, status_code: int) -> bool:
        return status_code in self._config.failure_status_codes

    async def force_open(self):
        async with self._lock:
            self._state = CircuitState.OPEN
            self._open_time = time.time()
            logger.warning(f"Circuit '{self._name}' forcefully set to OPEN")

    async def force_closed(self):
        async with self._lock:
            self._state = CircuitState.CLOSED
            self._metrics.reset()
            self._open_time = None
            logger.info(f"Circuit '{self._name}' forcefully set to CLOSED")

    async def reset(self):
        async with self._lock:
            self._state = CircuitState.CLOSED
            self._metrics.reset()
            self._open_time = None
            self._half_open_permissions = 0
            self._half_open_attempts = 0
            logger.info(f"Circuit '{self._name}' reset to initial state")


class CircuitBreakerMiddleware(BaseMiddleware):
    def __init__(
        self,
        config: Optional[CircuitBreakerConfig] = None,
        circuit_name: str = "default",
    ):
        super().__init__(name=f"circuit_breaker:{circuit_name}", middleware_type=MiddlewareType.AROUND)
        self._config = config or CircuitBreakerConfig()
        self._circuit_breaker = CircuitBreaker(self._config, circuit_name)
        self.enabled = self._config.enabled

    def update_config(self, config: CircuitBreakerConfig):
        self._config = config
        self.enabled = config.enabled
        self._circuit_breaker.update_config(config)

    @property
    def circuit_breaker(self) -> CircuitBreaker:
        return self._circuit_breaker

    async def __call__(
        self,
        request: Request,
        handler: NextHandler,
        context: GatewayContext,
    ) -> Response:
        if not self.enabled:
            return await handler(request)

        if not await self._circuit_breaker.can_execute():
            logger.warning(f"Circuit '{self._circuit_breaker.name}' is {self._circuit_breaker.state.value}, rejecting request")
            return web.Response(
                status=503,
                text="Service Unavailable - Circuit Breaker Open",
                content_type="text/plain"
            )

        try:
            response = await handler(request)
            
            if self._circuit_breaker.is_failure_status(response.status):
                await self._circuit_breaker.record_failure(response.status)
            else:
                await self._circuit_breaker.record_success()
            
            return response

        except Exception as e:
            await self._circuit_breaker.record_failure(500)
            logger.error(f"Error in circuit breaker middleware: {e}")
            raise
