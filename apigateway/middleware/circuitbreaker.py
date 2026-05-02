import asyncio
import logging
import math
import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Deque, Dict, List, Optional, Set, Tuple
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

DEFAULT_SLIDING_WINDOW_BUCKETS = 10
DEFAULT_SLIDING_WINDOW_BUCKET_DURATION_MS = 1000
GLOBAL_HALF_OPEN_PROBE_LIMIT = 10
GLOBAL_HALF_OPEN_PROBE_WINDOW_SECONDS = 1.0

_global_half_open_probes: Deque[Tuple[float, str]] = deque()
_global_half_open_lock = asyncio.Lock()


class CircuitState(Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class MetricsBucket:
    bucket_start_time: float
    total_requests: int = 0
    success_requests: int = 0
    failure_requests: int = 0
    slow_requests: int = 0


class SlidingWindowMetrics:
    def __init__(
        self,
        num_buckets: int = DEFAULT_SLIDING_WINDOW_BUCKETS,
        bucket_duration_ms: int = DEFAULT_SLIDING_WINDOW_BUCKET_DURATION_MS,
    ):
        self._num_buckets = num_buckets
        self._bucket_duration_ms = bucket_duration_ms
        self._buckets: Deque[MetricsBucket] = deque(maxlen=num_buckets)
        self._lock = asyncio.Lock()
        
        now = self._current_time_ms()
        for _ in range(num_buckets):
            bucket_start = now - (num_buckets - 1 - len(self._buckets)) * bucket_duration_ms
            self._buckets.append(MetricsBucket(bucket_start_time=bucket_start))

    @staticmethod
    def _current_time_ms() -> float:
        return time.time() * 1000

    async def _get_or_create_current_bucket(self) -> MetricsBucket:
        now = self._current_time_ms()
        
        if self._buckets:
            latest_bucket = self._buckets[-1]
            elapsed = now - latest_bucket.bucket_start_time
            
            if elapsed < self._bucket_duration_ms:
                return latest_bucket
            
            num_new_buckets = int(elapsed / self._bucket_duration_ms)
            for i in range(num_new_buckets):
                new_bucket_start = (
                    latest_bucket.bucket_start_time 
                    + (i + 1) * self._bucket_duration_ms
                )
                if len(self._buckets) >= self._num_buckets:
                    self._buckets.popleft()
                self._buckets.append(MetricsBucket(bucket_start_time=new_bucket_start))
            
            return self._buckets[-1]
        
        new_bucket = MetricsBucket(bucket_start_time=now)
        self._buckets.append(new_bucket)
        return new_bucket

    async def record_success(self):
        async with self._lock:
            bucket = await self._get_or_create_current_bucket()
            bucket.success_requests += 1
            bucket.total_requests += 1

    async def record_failure(self):
        async with self._lock:
            bucket = await self._get_or_create_current_bucket()
            bucket.failure_requests += 1
            bucket.total_requests += 1

    async def get_aggregated_metrics(self) -> Tuple[int, int, int]:
        async with self._lock:
            now = self._current_time_ms()
            window_start = now - (self._num_buckets * self._bucket_duration_ms)
            
            total = 0
            successes = 0
            failures = 0
            
            for bucket in self._buckets:
                if bucket.bucket_start_time >= window_start:
                    total += bucket.total_requests
                    successes += bucket.success_requests
                    failures += bucket.failure_requests
            
            return total, successes, failures

    async def reset(self):
        async with self._lock:
            now = self._current_time_ms()
            self._buckets.clear()
            for _ in range(self._num_buckets):
                bucket_start = now - (self._num_buckets - 1 - len(self._buckets)) * self._bucket_duration_ms
                self._buckets.append(MetricsBucket(bucket_start_time=bucket_start))

    @property
    async def error_percentage(self) -> float:
        total, _, failures = await self.get_aggregated_metrics()
        if total == 0:
            return 0.0
        return (failures / total) * 100.0

    @property
    async def total_requests(self) -> int:
        total, _, _ = await self.get_aggregated_metrics()
        return total


@dataclass
class CircuitMetrics:
    _sliding_window: SlidingWindowMetrics = field(default_factory=SlidingWindowMetrics)
    window_start_time: float = field(default_factory=time.time)

    def reset(self):
        asyncio.create_task(self._sliding_window.reset())
        self.window_start_time = time.time()

    @property
    async def total_requests(self) -> int:
        return await self._sliding_window.total_requests

    @property
    async def error_percentage(self) -> float:
        return await self._sliding_window.error_percentage

    async def record_success(self):
        await self._sliding_window.record_success()

    async def record_failure(self):
        await self._sliding_window.record_failure()

    async def get_aggregated(self) -> Tuple[int, int, int]:
        return await self._sliding_window.get_aggregated_metrics()


async def _acquire_global_half_open_probe(circuit_name: str) -> bool:
    global _global_half_open_probes
    
    async with _global_half_open_lock:
        now = time.time()
        
        while _global_half_open_probes:
            probe_time, _ = _global_half_open_probes[0]
            if now - probe_time > GLOBAL_HALF_OPEN_PROBE_WINDOW_SECONDS:
                _global_half_open_probes.popleft()
            else:
                break
        
        if len(_global_half_open_probes) >= GLOBAL_HALF_OPEN_PROBE_LIMIT:
            logger.debug(
                f"Global half-open probe limit reached ({GLOBAL_HALF_OPEN_PROBE_LIMIT}), "
                f"denying probe for circuit '{circuit_name}'"
            )
            return False
        
        _global_half_open_probes.append((now, circuit_name))
        return True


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
        self._consecutive_half_open_failures: int = 0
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
                
                backoff_multiplier = 1.0
                if self._consecutive_half_open_failures > 0:
                    backoff_multiplier = math.pow(2, self._consecutive_half_open_failures)
                
                sleep_window = self._config.sleep_window_seconds * backoff_multiplier
                
                if elapsed >= sleep_window:
                    if not await _acquire_global_half_open_probe(self._name):
                        return False
                    
                    self._state = CircuitState.HALF_OPEN
                    
                    initial_probes = min(
                        self._config.half_open_max_requests,
                        max(1, self._config.half_open_max_requests // (self._consecutive_half_open_failures + 1))
                    )
                    self._half_open_permissions = initial_probes
                    self._half_open_successes = 0
                    self._half_open_failures = 0
                    self._half_open_total = self._config.half_open_max_requests
                    
                    logger.info(
                        f"Circuit '{self._name}' transitioning from OPEN to HALF_OPEN. "
                        f"Initial probes: {initial_probes}, backoff multiplier: {backoff_multiplier}"
                    )
                    return True
                return False
            
            if self._state == CircuitState.HALF_OPEN:
                if self._half_open_permissions > 0:
                    self._half_open_permissions -= 1
                    return True
                return False
            
            return True

    async def record_success(self):
        await self._metrics.record_success()
        
        async with self._lock:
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
                        self._consecutive_half_open_failures = 0
                        logger.info(
                            f"Circuit '{self._name}' transitioning from HALF_OPEN to CLOSED "
                            f"(all {total_completed} probes successful)"
                        )
                    else:
                        self._state = CircuitState.OPEN
                        self._open_time = time.time()
                        self._consecutive_half_open_failures += 1
                        logger.warning(
                            f"Circuit '{self._name}' transitioning from HALF_OPEN to OPEN "
                            f"({self._half_open_failures}/{total_completed} probes failed, "
                            f"consecutive failures: {self._consecutive_half_open_failures})"
                        )

    async def record_failure(self, status_code: int):
        await self._metrics.record_failure()
        
        async with self._lock:
            total_requests = await self._metrics.total_requests
            error_percentage = await self._metrics.error_percentage
            
            if self._state == CircuitState.CLOSED:
                if total_requests >= self._config.request_volume_threshold:
                    if error_percentage >= self._config.error_threshold_percentage:
                        self._state = CircuitState.OPEN
                        self._open_time = time.time()
                        logger.warning(
                            f"Circuit '{self._name}' transitioning from CLOSED to OPEN. "
                            f"Error rate: {error_percentage:.1f}%, "
                            f"Threshold: {self._config.error_threshold_percentage}%, "
                            f"Total requests: {total_requests}"
                        )
            
            elif self._state == CircuitState.HALF_OPEN:
                self._half_open_failures += 1
                
                total_completed = self._half_open_successes + self._half_open_failures
                
                self._state = CircuitState.OPEN
                self._open_time = time.time()
                self._consecutive_half_open_failures += 1
                logger.warning(
                    f"Circuit '{self._name}' transitioning from HALF_OPEN to OPEN "
                    f"(failure detected at probe {total_completed}/{self._half_open_total}, "
                    f"consecutive failures: {self._consecutive_half_open_failures})"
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
