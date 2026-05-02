import asyncio
import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    List,
    Optional,
)
from collections import defaultdict
from aiohttp import web

from apigateway.middleware.base import (
    BaseMiddleware,
    GatewayContext,
    MiddlewareType,
    NextHandler,
    Request,
    Response,
)
from apigateway.config.schema import StatsConfig

logger = logging.getLogger(__name__)


@dataclass
class RequestMetrics:
    request_id: str
    route_name: str
    method: str
    path: str
    status_code: int
    start_time: float
    end_time: float
    latency_ms: float
    is_error: bool = False
    error_message: Optional[str] = None
    circuit_breaker_state: Optional[str] = None
    rate_limit_exceeded: bool = False
    retry_attempts: int = 0
    metadata: Dict[str, Any] = field(default_factory=dict)

    @property
    def success(self) -> bool:
        return not self.is_error and 200 <= self.status_code < 400


@dataclass
class AggregatedMetrics:
    total_requests: int = 0
    success_requests: int = 0
    error_requests: int = 0
    total_latency_ms: float = 0.0
    min_latency_ms: float = float("inf")
    max_latency_ms: float = 0.0
    status_counts: Dict[int, int] = field(default_factory=lambda: defaultdict(int))
    method_counts: Dict[str, int] = field(default_factory=lambda: defaultdict(int))
    route_counts: Dict[str, int] = field(default_factory=lambda: defaultdict(int))
    circuit_breaker_opens: int = 0
    rate_limit_exceeded: int = 0
    total_retries: int = 0
    window_start_time: float = field(default_factory=time.time)

    @property
    def avg_latency_ms(self) -> float:
        if self.total_requests == 0:
            return 0.0
        return self.total_latency_ms / self.total_requests

    @property
    def error_rate(self) -> float:
        if self.total_requests == 0:
            return 0.0
        return (self.error_requests / self.total_requests) * 100.0

    @property
    def success_rate(self) -> float:
        if self.total_requests == 0:
            return 0.0
        return (self.success_requests / self.total_requests) * 100.0

    @property
    def requests_per_second(self) -> float:
        elapsed = time.time() - self.window_start_time
        if elapsed <= 0:
            return 0.0
        return self.total_requests / elapsed

    def record(self, metrics: RequestMetrics):
        self.total_requests += 1
        
        if metrics.success:
            self.success_requests += 1
        else:
            self.error_requests += 1
        
        self.total_latency_ms += metrics.latency_ms
        self.min_latency_ms = min(self.min_latency_ms, metrics.latency_ms)
        self.max_latency_ms = max(self.max_latency_ms, metrics.latency_ms)
        
        self.status_counts[metrics.status_code] += 1
        self.method_counts[metrics.method] += 1
        self.route_counts[metrics.route_name] += 1
        
        if metrics.circuit_breaker_state == "open":
            self.circuit_breaker_opens += 1
        
        if metrics.rate_limit_exceeded:
            self.rate_limit_exceeded += 1
        
        self.total_retries += metrics.retry_attempts

    def reset(self):
        self.total_requests = 0
        self.success_requests = 0
        self.error_requests = 0
        self.total_latency_ms = 0.0
        self.min_latency_ms = float("inf")
        self.max_latency_ms = 0.0
        self.status_counts.clear()
        self.method_counts.clear()
        self.route_counts.clear()
        self.circuit_breaker_opens = 0
        self.rate_limit_exceeded = 0
        self.total_retries = 0
        self.window_start_time = time.time()


class MetricsReporter(ABC):
    @abstractmethod
    async def report(self, metrics: AggregatedMetrics, prefix: str = ""):
        pass

    async def start(self):
        pass

    async def stop(self):
        pass


class LoggingReporter(MetricsReporter):
    def __init__(self, log_level: int = logging.INFO):
        self._log_level = log_level

    async def report(self, metrics: AggregatedMetrics, prefix: str = ""):
        p = f"{prefix}." if prefix else ""
        
        log_message = (
            f"[{datetime.now().isoformat()}] Metrics Report:\n"
            f"  Total Requests: {metrics.total_requests}\n"
            f"  Success Rate: {metrics.success_rate:.1f}%\n"
            f"  Error Rate: {metrics.error_rate:.1f}%\n"
            f"  Avg Latency: {metrics.avg_latency_ms:.2f}ms\n"
            f"  Min Latency: {metrics.min_latency_ms:.2f}ms\n"
            f"  Max Latency: {metrics.max_latency_ms:.2f}ms\n"
            f"  Requests/sec: {metrics.requests_per_second:.2f}\n"
            f"  Circuit Breaker Opens: {metrics.circuit_breaker_opens}\n"
            f"  Rate Limit Exceeded: {metrics.rate_limit_exceeded}\n"
            f"  Total Retries: {metrics.total_retries}\n"
            f"  Status Codes: {dict(metrics.status_counts)}\n"
            f"  Routes: {dict(metrics.route_counts)}"
        )
        
        logger.log(self._log_level, log_message)


class MetricsCollector:
    def __init__(self, config: Optional[StatsConfig] = None):
        self._config = config or StatsConfig()
        self._enabled = self._config.enabled
        self._metrics_queue: Optional[asyncio.Queue] = None
        self._aggregated_metrics = AggregatedMetrics()
        self._reporters: List[MetricsReporter] = []
        self._report_task: Optional[asyncio.Task] = None
        self._consumer_task: Optional[asyncio.Task] = None
        self._aggregate_lock = asyncio.Lock()
        self._running = False

    @property
    def enabled(self) -> bool:
        return self._enabled

    @property
    def aggregated_metrics(self) -> AggregatedMetrics:
        return self._aggregated_metrics

    def update_config(self, config: StatsConfig):
        self._config = config
        self._enabled = config.enabled

    def add_reporter(self, reporter: MetricsReporter):
        self._reporters.append(reporter)
        logger.info(f"Added metrics reporter: {type(reporter).__name__}")

    def remove_reporter(self, reporter: MetricsReporter):
        if reporter in self._reporters:
            self._reporters.remove(reporter)

    async def collect(self, metrics: RequestMetrics):
        if not self._enabled or not self._running:
            return
        
        if self._metrics_queue is None:
            return
        
        try:
            self._metrics_queue.put_nowait(metrics)
        except asyncio.QueueFull:
            logger.warning("Metrics queue is full, dropping metrics")

    async def _consume_metrics(self):
        if self._metrics_queue is None:
            return
        
        while self._running:
            try:
                batch = []
                try:
                    while len(batch) < 100:
                        metrics = await asyncio.wait_for(
                            self._metrics_queue.get(),
                            timeout=0.1
                        )
                        batch.append(metrics)
                except asyncio.TimeoutError:
                    pass
                
                if batch:
                    async with self._aggregate_lock:
                        for metrics in batch:
                            self._aggregated_metrics.record(metrics)
                    
                    for metrics in batch:
                        self._metrics_queue.task_done()
                        
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error consuming metrics: {e}")

    async def report(self):
        if not self._enabled:
            return
        
        if len(self._reporters) == 0:
            return
        
        async with self._aggregate_lock:
            aggregated = self._aggregated_metrics
            self._aggregated_metrics = AggregatedMetrics()
        
        prefix = self._config.metrics_prefix
        
        for reporter in self._reporters:
            try:
                await reporter.report(aggregated, prefix)
            except Exception as e:
                logger.error(f"Error in metrics reporter {type(reporter).__name__}: {e}")

    async def start(self):
        if not self._enabled:
            return
        
        self._metrics_queue = asyncio.Queue(maxsize=10000)
        self._running = True
        
        for reporter in self._reporters:
            await reporter.start()
        
        self._consumer_task = asyncio.create_task(self._consume_metrics())
        logger.info("Started metrics consumer task")
        
        if self._config.report_interval_seconds > 0:
            self._report_task = asyncio.create_task(self._periodic_report())
            logger.info(f"Started periodic metrics reporting with interval {self._config.report_interval_seconds}s")

    async def stop(self):
        self._running = False
        
        if self._consumer_task:
            self._consumer_task.cancel()
            try:
                await self._consumer_task
            except asyncio.CancelledError:
                pass
        
        if self._report_task:
            self._report_task.cancel()
            try:
                await self._report_task
            except asyncio.CancelledError:
                pass
        
        if self._metrics_queue and not self._metrics_queue.empty():
            logger.info(f"Processing remaining {self._metrics_queue.qsize()} metrics before shutdown")
            async with self._aggregate_lock:
                while not self._metrics_queue.empty():
                    try:
                        metrics = self._metrics_queue.get_nowait()
                        self._aggregated_metrics.record(metrics)
                    except asyncio.QueueEmpty:
                        break
        
        if self._metrics_queue and self._aggregated_metrics.total_requests > 0:
            await self.report()
        
        for reporter in self._reporters:
            await reporter.stop()
        
        logger.info("Stopped metrics collector")

    async def _periodic_report(self):
        while self._running:
            try:
                await asyncio.sleep(self._config.report_interval_seconds)
                await self.report()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in periodic metrics report: {e}")


class StatsMiddleware(BaseMiddleware):
    def __init__(
        self,
        config: Optional[StatsConfig] = None,
        collector: Optional[MetricsCollector] = None,
    ):
        super().__init__(name="stats", middleware_type=MiddlewareType.AROUND)
        self._config = config or StatsConfig()
        self._collector = collector or MetricsCollector(self._config)
        self.enabled = self._config.enabled

    @property
    def collector(self) -> MetricsCollector:
        return self._collector

    def update_config(self, config: StatsConfig):
        self._config = config
        self.enabled = config.enabled
        self._collector.update_config(config)

    async def __call__(
        self,
        request: Request,
        handler: NextHandler,
        context: GatewayContext,
    ) -> Response:
        if not self.enabled:
            return await handler(request)

        start_time = time.time()
        route_name = context.route_config.name if context.route_config else "unknown"
        
        try:
            response = await handler(request)
            
            end_time = time.time()
            latency_ms = (end_time - start_time) * 1000
            
            metrics = RequestMetrics(
                request_id=context.request_id,
                route_name=route_name,
                method=request.method,
                path=request.path,
                status_code=response.status,
                start_time=start_time,
                end_time=end_time,
                latency_ms=latency_ms,
                is_error=response.status >= 500,
                circuit_breaker_state=context.metadata.get("circuit_breaker_state"),
                rate_limit_exceeded=context.metadata.get("rate_limit_exceeded", False),
                retry_attempts=context.metadata.get("retry_attempts", 0),
                metadata=dict(context.metadata),
            )
            
            await self._collector.collect(metrics)
            
            return response
            
        except Exception as e:
            end_time = time.time()
            latency_ms = (end_time - start_time) * 1000
            
            metrics = RequestMetrics(
                request_id=context.request_id,
                route_name=route_name,
                method=request.method,
                path=request.path,
                status_code=500,
                start_time=start_time,
                end_time=end_time,
                latency_ms=latency_ms,
                is_error=True,
                error_message=str(e),
                circuit_breaker_state=context.metadata.get("circuit_breaker_state"),
                rate_limit_exceeded=context.metadata.get("rate_limit_exceeded", False),
                retry_attempts=context.metadata.get("retry_attempts", 0),
                metadata=dict(context.metadata),
            )
            
            await self._collector.collect(metrics)
            raise

    async def start(self):
        await self._collector.start()

    async def stop(self):
        await self._collector.stop()
