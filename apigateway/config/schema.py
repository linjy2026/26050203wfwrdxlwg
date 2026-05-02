from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any
from enum import Enum


class RateLimitAlgorithm(Enum):
    TOKEN_BUCKET = "token_bucket"
    LEAKY_BUCKET = "leaky_bucket"


class RetryBackoffAlgorithm(Enum):
    FIXED = "fixed"
    EXPONENTIAL = "exponential"
    LINEAR = "linear"


@dataclass
class ServerConfig:
    host: str = "0.0.0.0"
    port: int = 8080
    workers: int = 1


@dataclass
class CircuitBreakerConfig:
    enabled: bool = True
    error_threshold_percentage: float = 50.0
    request_volume_threshold: int = 10
    sleep_window_seconds: float = 5.0
    half_open_max_requests: int = 3
    failure_status_codes: List[int] = field(default_factory=lambda: [500, 502, 503, 504])


@dataclass
class RateLimiterConfig:
    enabled: bool = True
    algorithm: RateLimitAlgorithm = RateLimitAlgorithm.TOKEN_BUCKET
    rate: float = 100.0
    capacity: int = 100
    burst: int = 10


@dataclass
class RetryConfig:
    enabled: bool = True
    max_attempts: int = 3
    backoff_algorithm: RetryBackoffAlgorithm = RetryBackoffAlgorithm.EXPONENTIAL
    initial_delay_seconds: float = 0.1
    max_delay_seconds: float = 5.0
    retryable_status_codes: List[int] = field(default_factory=lambda: [500, 502, 503, 504])
    retryable_methods: List[str] = field(default_factory=lambda: ["GET", "HEAD", "PUT", "DELETE"])


@dataclass
class TimeoutConfig:
    enabled: bool = True
    total_timeout_seconds: float = 30.0
    connect_timeout_seconds: float = 5.0
    read_timeout_seconds: float = 10.0


@dataclass
class StatsConfig:
    enabled: bool = True
    report_interval_seconds: float = 60.0
    metrics_prefix: str = "apigateway"


@dataclass
class RouteConfig:
    name: str
    path: str
    target_url: str
    methods: List[str] = field(default_factory=lambda: ["GET", "POST", "PUT", "DELETE", "PATCH"])
    strip_prefix: bool = False
    circuit_breaker: Optional[CircuitBreakerConfig] = None
    rate_limiter: Optional[RateLimiterConfig] = None
    retry: Optional[RetryConfig] = None
    timeout: Optional[TimeoutConfig] = None


@dataclass
class GatewayConfig:
    server: ServerConfig = field(default_factory=ServerConfig)
    routes: List[RouteConfig] = field(default_factory=list)
    global_circuit_breaker: Optional[CircuitBreakerConfig] = None
    global_rate_limiter: Optional[RateLimiterConfig] = None
    global_retry: Optional[RetryConfig] = None
    global_timeout: Optional[TimeoutConfig] = None
    stats: Optional[StatsConfig] = None
