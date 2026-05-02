import asyncio
import logging
import math
import time
from dataclasses import dataclass, field
from typing import Dict, Optional
from abc import ABC, abstractmethod
from aiohttp import web

from apigateway.middleware.base import (
    BaseMiddleware,
    GatewayContext,
    MiddlewareType,
    NextHandler,
    Request,
    Response,
)
from apigateway.config.schema import RateLimiterConfig, RateLimitAlgorithm

logger = logging.getLogger(__name__)

MIN_TIME_ELAPSED = 1e-9
MAX_PRECISION_ERROR = 1e-10


def _get_monotonic_time() -> float:
    return time.perf_counter()


@dataclass
class RateLimitMetrics:
    total_requests: int = 0
    allowed_requests: int = 0
    rejected_requests: int = 0
    last_refresh_time: float = field(default_factory=_get_monotonic_time)

    def reset(self):
        self.total_requests = 0
        self.allowed_requests = 0
        self.rejected_requests = 0
        self.last_refresh_time = _get_monotonic_time()


class BaseRateLimiter(ABC):
    def __init__(self, config: RateLimiterConfig, key: str = "default"):
        self._config = config
        self._key = key
        self._metrics = RateLimitMetrics()
        self._lock = asyncio.Lock()

    @property
    def key(self) -> str:
        return self._key

    @property
    def metrics(self) -> RateLimitMetrics:
        return self._metrics

    @property
    def config(self) -> RateLimiterConfig:
        return self._config

    def update_config(self, config: RateLimiterConfig):
        self._config = config

    @abstractmethod
    async def acquire(self) -> bool:
        pass

    @abstractmethod
    async def try_acquire(self, permits: int = 1) -> bool:
        pass


class TokenBucketRateLimiter(BaseRateLimiter):
    def __init__(self, config: RateLimiterConfig, key: str = "default"):
        super().__init__(config, key)
        self._tokens: float = float(config.capacity)
        self._last_refill_time: float = _get_monotonic_time()
        self._rate_per_second = float(config.rate)
        self._capacity = float(config.capacity)

    async def acquire(self) -> bool:
        return await self.try_acquire(1)

    async def try_acquire(self, permits: int = 1) -> bool:
        async with self._lock:
            self._metrics.total_requests += 1
            
            self._refill()
            
            if permits <= 0:
                permits = 1
            
            if self._tokens >= float(permits) - MAX_PRECISION_ERROR:
                self._tokens -= float(permits)
                if self._tokens < 0:
                    self._tokens = 0.0
                self._metrics.allowed_requests += 1
                return True
            else:
                self._metrics.rejected_requests += 1
                return False

    def _refill(self):
        now = _get_monotonic_time()
        elapsed = now - self._last_refill_time
        
        if elapsed <= MIN_TIME_ELAPSED:
            return
        
        if elapsed < 0:
            self._last_refill_time = now
            return
        
        max_elapsed = 3600.0
        if elapsed > max_elapsed:
            elapsed = max_elapsed
            self._tokens = self._capacity
            self._last_refill_time = now
            return
        
        new_tokens = elapsed * self._rate_per_second
        
        if new_tokens > self._capacity:
            self._tokens = self._capacity
        else:
            self._tokens = min(self._capacity, self._tokens + new_tokens)
        
        if self._tokens > self._capacity:
            self._tokens = self._capacity
        
        fractional_tokens = math.modf(self._tokens)
        if fractional_tokens[0] < MAX_PRECISION_ERROR:
            self._tokens = float(fractional_tokens[1])
        
        self._last_refill_time = now


class LeakyBucketRateLimiter(BaseRateLimiter):
    def __init__(self, config: RateLimiterConfig, key: str = "default"):
        super().__init__(config, key)
        self._water: float = 0.0
        self._last_leak_time: float = _get_monotonic_time()
        self._rate_per_second = float(config.rate)
        self._capacity = float(config.capacity)

    async def acquire(self) -> bool:
        return await self.try_acquire(1)

    async def try_acquire(self, permits: int = 1) -> bool:
        async with self._lock:
            self._metrics.total_requests += 1
            
            self._leak()
            
            if permits <= 0:
                permits = 1
            
            float_permits = float(permits)
            
            if self._water + float_permits <= self._capacity + MAX_PRECISION_ERROR:
                self._water += float_permits
                if self._water > self._capacity:
                    self._water = self._capacity
                self._metrics.allowed_requests += 1
                return True
            else:
                self._metrics.rejected_requests += 1
                return False

    def _leak(self):
        now = _get_monotonic_time()
        elapsed = now - self._last_leak_time
        
        if elapsed <= MIN_TIME_ELAPSED:
            return
        
        if elapsed < 0:
            self._last_leak_time = now
            return
        
        max_elapsed = 3600.0
        if elapsed > max_elapsed:
            elapsed = max_elapsed
            self._water = 0.0
            self._last_leak_time = now
            return
        
        leaked = elapsed * self._rate_per_second
        
        if leaked >= self._water:
            self._water = 0.0
        else:
            self._water = max(0.0, self._water - leaked)
        
        if self._water < MAX_PRECISION_ERROR:
            self._water = 0.0
        
        self._last_leak_time = now


DEFAULT_RATE_LIMITER_MAX_ENTRIES = 10000
DEFAULT_RATE_LIMITER_TTL_SECONDS = 300


@dataclass
class RateLimiterEntry:
    limiter: BaseRateLimiter
    config: RateLimiterConfig
    last_access_time: float


class RateLimiterRegistry:
    def __init__(
        self,
        max_entries: int = DEFAULT_RATE_LIMITER_MAX_ENTRIES,
        ttl_seconds: float = DEFAULT_RATE_LIMITER_TTL_SECONDS,
    ):
        self._limiters: Dict[str, RateLimiterEntry] = {}
        self._max_entries = max_entries
        self._ttl_seconds = ttl_seconds
        self._lock = asyncio.Lock()
        self._cleanup_task: Optional[asyncio.Task] = None

    def start_cleanup(self):
        if self._cleanup_task is None or self._cleanup_task.done():
            self._cleanup_task = asyncio.create_task(self._periodic_cleanup())

    def stop_cleanup(self):
        if self._cleanup_task and not self._cleanup_task.done():
            self._cleanup_task.cancel()

    async def _periodic_cleanup(self):
        while True:
            try:
                await asyncio.sleep(self._ttl_seconds / 2)
                await self._cleanup_expired()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in rate limiter cleanup: {e}")

    async def _cleanup_expired(self):
        async with self._lock:
            now = _get_monotonic_time()
            keys_to_remove = []
            
            for key, entry in self._limiters.items():
                if now - entry.last_access_time > self._ttl_seconds:
                    keys_to_remove.append(key)
            
            for key in keys_to_remove:
                del self._limiters[key]
            
            if keys_to_remove:
                logger.debug(f"Cleaned up {len(keys_to_remove)} expired rate limiters")

    async def _evict_if_needed(self):
        if len(self._limiters) >= self._max_entries:
            sorted_entries = sorted(
                self._limiters.items(),
                key=lambda x: x[1].last_access_time
            )
            
            num_to_evict = max(1, len(self._limiters) - self._max_entries // 2)
            
            for key, _ in sorted_entries[:num_to_evict]:
                del self._limiters[key]
            
            logger.warning(
                f"Rate limiter registry reached max entries ({self._max_entries}), "
                f"evicted {num_to_evict} least recently used entries"
            )

    async def get_or_create(
        self,
        key: str,
        config: RateLimiterConfig,
    ) -> BaseRateLimiter:
        async with self._lock:
            now = _get_monotonic_time()
            
            if key in self._limiters:
                entry = self._limiters[key]
                entry.last_access_time = now
                
                if entry.config != config:
                    entry.limiter.update_config(config)
                    entry.config = config
                
                return entry.limiter
            
            await self._evict_if_needed()
            
            limiter = self._create_limiter(key, config)
            self._limiters[key] = RateLimiterEntry(
                limiter=limiter,
                config=config,
                last_access_time=now,
            )
            
            return limiter

    def _create_limiter(self, key: str, config: RateLimiterConfig) -> BaseRateLimiter:
        if config.algorithm == RateLimitAlgorithm.TOKEN_BUCKET:
            return TokenBucketRateLimiter(config, key)
        elif config.algorithm == RateLimitAlgorithm.LEAKY_BUCKET:
            return LeakyBucketRateLimiter(config, key)
        else:
            return TokenBucketRateLimiter(config, key)

    def get(self, key: str) -> Optional[BaseRateLimiter]:
        entry = self._limiters.get(key)
        return entry.limiter if entry else None

    async def remove(self, key: str):
        async with self._lock:
            self._limiters.pop(key, None)

    async def clear(self):
        async with self._lock:
            self._limiters.clear()

    @property
    def size(self) -> int:
        return len(self._limiters)


class RateLimiterMiddleware(BaseMiddleware):
    def __init__(
        self,
        config: Optional[RateLimiterConfig] = None,
        key_generator: Optional[callable] = None,
    ):
        super().__init__(name="rate_limiter", middleware_type=MiddlewareType.AROUND)
        self._config = config or RateLimiterConfig()
        self._registry = RateLimiterRegistry()
        self._key_generator = key_generator or self._default_key_generator
        self.enabled = self._config.enabled
        self._started = False

    def update_config(self, config: RateLimiterConfig):
        self._config = config
        self.enabled = config.enabled

    def start(self):
        if not self._started:
            self._registry.start_cleanup()
            self._started = True
            logger.info("Rate limiter middleware cleanup task started")

    def stop(self):
        if self._started:
            self._registry.stop_cleanup()
            self._started = False
            logger.info("Rate limiter middleware cleanup task stopped")

    def _default_key_generator(self, request: Request, context: GatewayContext) -> str:
        route_path = context.route_config.path if context.route_config else "default"
        client_ip = request.remote or "unknown"
        return f"{route_path}:{client_ip}"

    async def __call__(
        self,
        request: Request,
        handler: NextHandler,
        context: GatewayContext,
    ) -> Response:
        if not self.enabled:
            return await handler(request)

        if not self._started:
            self.start()

        key = self._key_generator(request, context)
        limiter = await self._registry.get_or_create(key, self._config)
        
        acquired = await limiter.try_acquire(1)
        
        if not acquired:
            logger.warning(f"Rate limit exceeded for key: {key}")
            return web.Response(
                status=429,
                text="Too Many Requests",
                content_type="text/plain",
                headers={
                    "Retry-After": str(int(1 / self._config.rate) + 1)
                }
            )
        
        response = await handler(request)
        
        return response

    @property
    def registry(self) -> RateLimiterRegistry:
        return self._registry
