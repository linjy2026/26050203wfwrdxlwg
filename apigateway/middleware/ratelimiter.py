import asyncio
import logging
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


@dataclass
class RateLimitMetrics:
    total_requests: int = 0
    allowed_requests: int = 0
    rejected_requests: int = 0
    last_refresh_time: float = field(default_factory=time.time)

    def reset(self):
        self.total_requests = 0
        self.allowed_requests = 0
        self.rejected_requests = 0
        self.last_refresh_time = time.time()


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
        self._tokens: float = config.capacity
        self._last_refill_time: float = time.time()
        self._rate_per_second = config.rate

    async def acquire(self) -> bool:
        return await self.try_acquire(1)

    async def try_acquire(self, permits: int = 1) -> bool:
        async with self._lock:
            self._metrics.total_requests += 1
            
            self._refill()
            
            if self._tokens >= permits:
                self._tokens -= permits
                self._metrics.allowed_requests += 1
                return True
            else:
                self._metrics.rejected_requests += 1
                return False

    def _refill(self):
        now = time.time()
        elapsed = now - self._last_refill_time
        
        if elapsed > 0:
            new_tokens = elapsed * self._rate_per_second
            self._tokens = min(self._config.capacity, self._tokens + new_tokens)
            self._last_refill_time = now


class LeakyBucketRateLimiter(BaseRateLimiter):
    def __init__(self, config: RateLimiterConfig, key: str = "default"):
        super().__init__(config, key)
        self._water: float = 0.0
        self._last_leak_time: float = time.time()
        self._rate_per_second = config.rate
        self._capacity = config.capacity

    async def acquire(self) -> bool:
        return await self.try_acquire(1)

    async def try_acquire(self, permits: int = 1) -> bool:
        async with self._lock:
            self._metrics.total_requests += 1
            
            self._leak()
            
            if self._water + permits <= self._capacity:
                self._water += permits
                self._metrics.allowed_requests += 1
                return True
            else:
                self._metrics.rejected_requests += 1
                return False

    def _leak(self):
        now = time.time()
        elapsed = now - self._last_leak_time
        
        if elapsed > 0:
            leaked = elapsed * self._rate_per_second
            self._water = max(0.0, self._water - leaked)
            self._last_leak_time = now


class RateLimiterRegistry:
    def __init__(self):
        self._limiters: Dict[str, BaseRateLimiter] = {}
        self._configs: Dict[str, RateLimiterConfig] = {}
        self._lock = asyncio.Lock()

    async def get_or_create(
        self,
        key: str,
        config: RateLimiterConfig,
    ) -> BaseRateLimiter:
        async with self._lock:
            if key in self._limiters:
                existing_config = self._configs.get(key)
                if existing_config != config:
                    self._limiters[key].update_config(config)
                    self._configs[key] = config
                return self._limiters[key]
            
            limiter = self._create_limiter(key, config)
            self._limiters[key] = limiter
            self._configs[key] = config
            return limiter

    def _create_limiter(self, key: str, config: RateLimiterConfig) -> BaseRateLimiter:
        if config.algorithm == RateLimitAlgorithm.TOKEN_BUCKET:
            return TokenBucketRateLimiter(config, key)
        elif config.algorithm == RateLimitAlgorithm.LEAKY_BUCKET:
            return LeakyBucketRateLimiter(config, key)
        else:
            return TokenBucketRateLimiter(config, key)

    def get(self, key: str) -> Optional[BaseRateLimiter]:
        return self._limiters.get(key)

    async def remove(self, key: str):
        async with self._lock:
            self._limiters.pop(key, None)
            self._configs.pop(key, None)

    async def clear(self):
        async with self._lock:
            self._limiters.clear()
            self._configs.clear()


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

    def update_config(self, config: RateLimiterConfig):
        self._config = config
        self.enabled = config.enabled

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
