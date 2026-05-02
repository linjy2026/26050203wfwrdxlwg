#!/usr/bin/env python3
"""API Gateway Test Suite - Unit Tests for All Modules"""

import asyncio
import sys
import time
from unittest.mock import AsyncMock, Mock, patch

sys.path.insert(0, '.')


class TestConfigModule:
    """Test configuration module"""
    
    @staticmethod
    def test_config_schema():
        """Test configuration data classes"""
        from apigateway.config.schema import (
            ServerConfig,
            CircuitBreakerConfig,
            RateLimiterConfig,
            RetryConfig,
            TimeoutConfig,
            StatsConfig,
            RouteConfig,
            GatewayConfig,
            RateLimitAlgorithm,
            RetryBackoffAlgorithm,
        )
        
        server = ServerConfig(host="127.0.0.1", port=8080)
        assert server.host == "127.0.0.1"
        assert server.port == 8080
        
        cb = CircuitBreakerConfig(
            error_threshold_percentage=50.0,
            request_volume_threshold=10,
            sleep_window_seconds=5.0,
        )
        assert cb.error_threshold_percentage == 50.0
        assert cb.request_volume_threshold == 10
        
        rl = RateLimiterConfig(
            algorithm=RateLimitAlgorithm.TOKEN_BUCKET,
            rate=100.0,
            capacity=100,
        )
        assert rl.algorithm == RateLimitAlgorithm.TOKEN_BUCKET
        assert rl.rate == 100.0
        
        retry = RetryConfig(
            max_attempts=3,
            backoff_algorithm=RetryBackoffAlgorithm.EXPONENTIAL,
            initial_delay_seconds=0.1,
        )
        assert retry.max_attempts == 3
        assert retry.backoff_algorithm == RetryBackoffAlgorithm.EXPONENTIAL
        
        route = RouteConfig(
            name="test",
            path="/api/test",
            target_url="http://localhost:8081/test",
        )
        assert route.name == "test"
        assert route.path == "/api/test"
        
        gateway = GatewayConfig(server=server, routes=[route])
        assert gateway.server == server
        assert len(gateway.routes) == 1
        
        print("✓ Config schema tests passed")

    @staticmethod
    def test_config_loader():
        """Test configuration loader"""
        from apigateway.config.loader import ConfigLoader
        from apigateway.config.schema import GatewayConfig
        
        loader = ConfigLoader("config.yaml")
        config = loader.load_config()
        
        assert isinstance(config, GatewayConfig)
        assert config.server.port == 8080
        assert len(config.routes) > 0
        
        print("✓ Config loader tests passed")


class TestMiddlewareModule:
    """Test middleware module"""
    
    @staticmethod
    def test_base_middleware():
        """Test base middleware"""
        from apigateway.middleware.base import (
            BaseMiddleware,
            SimpleMiddleware,
            MiddlewareType,
            GatewayContext,
        )
        
        class TestMiddleware(BaseMiddleware):
            def __init__(self):
                super().__init__("test", MiddlewareType.AROUND)
                self.before_called = False
                self.after_called = False
            
            async def __call__(self, request, handler, context):
                self.before_called = True
                response = await handler(request)
                self.after_called = True
                return response
        
        mw = TestMiddleware()
        assert mw.name == "test"
        assert mw.type == MiddlewareType.AROUND
        assert mw.enabled == True
        
        simple = SimpleMiddleware(
            name="simple",
            before_handler=AsyncMock(return_value=(True, None)),
            after_handler=AsyncMock(return_value="response"),
        )
        assert simple.name == "simple"
        
        ctx = GatewayContext(
            request_id="test-123",
            start_time=time.time(),
        )
        assert ctx.request_id == "test-123"
        assert ctx.metadata == {}
        
        print("✓ Base middleware tests passed")

    @staticmethod
    async def test_middleware_chain():
        """Test middleware chain"""
        from apigateway.middleware.base import (
            BaseMiddleware,
            SimpleMiddleware,
            MiddlewareType,
            GatewayContext,
        )
        from apigateway.middleware.chain import MiddlewareChain
        
        execution_order = []
        
        class OrderMiddleware(BaseMiddleware):
            def __init__(self, name: str, order: int):
                super().__init__(name, MiddlewareType.AROUND)
                self.order = order
            
            async def __call__(self, request, handler, context):
                execution_order.append(f"before-{self.order}")
                response = await handler(request)
                execution_order.append(f"after-{self.order}")
                return response
        
        chain = MiddlewareChain()
        chain.add(OrderMiddleware("first", 1))
        chain.add(OrderMiddleware("second", 2))
        
        assert chain.middleware_count == 2
        
        mock_request = Mock()
        mock_request.path = "/test"
        
        async def final_handler(req):
            execution_order.append("handler")
            return "response"
        
        wrapped = chain.create_handler(final_handler)
        response = await wrapped(mock_request)
        
        assert response == "response"
        assert execution_order == [
            "before-1", "before-2", "handler", "after-2", "after-1"
        ]
        
        print("✓ Middleware chain tests passed")


class TestCircuitBreaker:
    """Test circuit breaker module"""
    
    @staticmethod
    async def test_circuit_breaker_states():
        """Test circuit breaker states"""
        from apigateway.middleware.circuitbreaker import (
            CircuitBreaker,
            CircuitState,
            CircuitBreakerConfig,
        )
        
        config = CircuitBreakerConfig(
            error_threshold_percentage=50.0,
            request_volume_threshold=5,
            sleep_window_seconds=0.1,
            half_open_max_requests=2,
        )
        
        cb = CircuitBreaker(config, "test")
        
        assert cb.state == CircuitState.CLOSED
        assert await cb.can_execute() == True
        
        for _ in range(5):
            await cb.record_failure(500)
        
        assert cb.metrics.error_percentage == 100.0
        assert await cb.can_execute() == False
        assert cb.state == CircuitState.OPEN
        
        await asyncio.sleep(0.15)
        
        assert await cb.can_execute() == True
        assert cb.state == CircuitState.HALF_OPEN
        
        assert await cb.can_execute() == True
        assert await cb.can_execute() == False
        
        await cb.record_success()
        await cb.record_success()
        
        assert cb.state == CircuitState.CLOSED
        
        await cb.force_open()
        assert cb.state == CircuitState.OPEN
        
        await cb.force_closed()
        assert cb.state == CircuitState.CLOSED
        
        print("✓ Circuit breaker tests passed")


class TestRateLimiter:
    """Test rate limiter module"""
    
    @staticmethod
    async def test_token_bucket():
        """Test token bucket rate limiter"""
        from apigateway.middleware.ratelimiter import (
            TokenBucketRateLimiter,
            RateLimiterConfig,
            RateLimitAlgorithm,
        )
        
        config = RateLimiterConfig(
            algorithm=RateLimitAlgorithm.TOKEN_BUCKET,
            rate=10.0,
            capacity=5,
        )
        
        limiter = TokenBucketRateLimiter(config, "test")
        
        for _ in range(5):
            assert await limiter.try_acquire(1) == True
        
        assert await limiter.try_acquire(1) == False
        assert limiter.metrics.rejected_requests == 1
        
        await asyncio.sleep(0.3)
        
        assert await limiter.try_acquire(1) == True
        
        print("✓ Token bucket rate limiter tests passed")

    @staticmethod
    async def test_leaky_bucket():
        """Test leaky bucket rate limiter"""
        from apigateway.middleware.ratelimiter import (
            LeakyBucketRateLimiter,
            RateLimiterConfig,
            RateLimitAlgorithm,
        )
        
        config = RateLimiterConfig(
            algorithm=RateLimitAlgorithm.LEAKY_BUCKET,
            rate=5.0,
            capacity=3,
        )
        
        limiter = LeakyBucketRateLimiter(config, "test")
        
        for _ in range(3):
            assert await limiter.try_acquire(1) == True
        
        assert await limiter.try_acquire(1) == False
        
        await asyncio.sleep(0.3)
        
        assert await limiter.try_acquire(1) == True
        
        print("✓ Leaky bucket rate limiter tests passed")


class TestRetry:
    """Test retry module"""
    
    @staticmethod
    async def test_backoff_strategies():
        """Test backoff strategies"""
        from apigateway.middleware.retry import (
            FixedBackoff,
            ExponentialBackoff,
            LinearBackoff,
        )
        
        fixed = FixedBackoff(delay_seconds=0.5, max_delay_seconds=2.0)
        assert fixed.get_delay(1) == 0.5
        assert fixed.get_delay(5) == 0.5
        
        exp = ExponentialBackoff(initial_delay_seconds=0.1, max_delay_seconds=5.0)
        assert exp.get_delay(1) == 0.1
        assert exp.get_delay(2) == 0.2
        assert exp.get_delay(3) == 0.4
        assert exp.get_delay(5) == 1.6
        
        linear = LinearBackoff(initial_delay_seconds=0.1, max_delay_seconds=2.0, increment_seconds=0.1)
        assert linear.get_delay(1) == 0.1
        assert linear.get_delay(2) == 0.2
        assert linear.get_delay(5) == 0.5
        
        print("✓ Backoff strategy tests passed")

    @staticmethod
    async def test_retry_policy():
        """Test retry policy"""
        from apigateway.middleware.retry import (
            RetryPolicy,
            RetryConfig,
            RetryBackoffAlgorithm,
        )
        
        config = RetryConfig(
            max_attempts=3,
            backoff_algorithm=RetryBackoffAlgorithm.FIXED,
            initial_delay_seconds=0.01,
            retryable_status_codes=[500, 503],
            retryable_methods=["GET", "HEAD"],
        )
        
        policy = RetryPolicy(config)
        
        assert policy.should_retry(attempt=1, response=None, exception=Exception(), method="GET") == True
        assert policy.should_retry(attempt=3, response=None, exception=Exception(), method="GET") == False
        assert policy.should_retry(attempt=1, response=None, exception=Exception(), method="POST") == False
        
        class MockResponse:
            def __init__(self, status):
                self.status = status
        
        assert policy.should_retry(attempt=1, response=MockResponse(500), exception=None, method="GET") == True
        assert policy.should_retry(attempt=1, response=MockResponse(200), exception=None, method="GET") == False
        
        print("✓ Retry policy tests passed")


class TestRouter:
    """Test router module"""
    
    @staticmethod
    def test_target_url():
        """Test target URL parsing"""
        from apigateway.router.router import TargetURL
        
        url = TargetURL.parse("http://localhost:8081/api/users?foo=bar")
        assert url.scheme == "http"
        assert url.host == "localhost"
        assert url.port == 8081
        assert url.path == "/api/users"
        assert url.query == "foo=bar"
        
        assert url.build_url() == "http://localhost:8081/api/users?foo=bar"
        assert url.build_url(path="/api/posts") == "http://localhost:8081/api/posts?foo=bar"
        
        https_url = TargetURL.parse("https://example.com:4433/secure")
        assert https_url.scheme == "https"
        assert https_url.port == 4433
        
        print("✓ Target URL tests passed")

    @staticmethod
    def test_route_matching():
        """Test route matching"""
        from apigateway.router.router import Router, TargetURL
        from apigateway.config.schema import RouteConfig
        
        router = Router()
        
        router.add_route(RouteConfig(
            name="users",
            path="/api/users",
            target_url="http://localhost:8081/users",
            methods=["GET", "POST"],
        ))
        
        router.add_route(RouteConfig(
            name="user_detail",
            path="/api/users/{id}",
            target_url="http://localhost:8081/users",
            methods=["GET", "PUT", "DELETE"],
        ))
        
        match = router.match("/api/users", "GET")
        assert match is not None
        assert match.route.name == "users"
        
        match = router.match("/api/users/123", "GET")
        assert match is not None
        assert match.route.name == "user_detail"
        assert match.path_params.get("id") == "123"
        
        assert router.match("/api/other", "GET") is None
        assert router.match("/api/users", "DELETE") is None
        
        print("✓ Route matching tests passed")


class TestStats:
    """Test stats module"""
    
    @staticmethod
    def test_metrics_recording():
        """Test metrics recording"""
        from apigateway.stats.reporter import (
            RequestMetrics,
            AggregatedMetrics,
        )
        
        aggregated = AggregatedMetrics()
        
        for i in range(10):
            metrics = RequestMetrics(
                request_id=f"req-{i}",
                route_name="test",
                method="GET",
                path="/api/test",
                status_code=200 if i < 8 else 500,
                start_time=time.time() - 0.1,
                end_time=time.time(),
                latency_ms=100.0,
            )
            aggregated.record(metrics)
        
        assert aggregated.total_requests == 10
        assert aggregated.success_requests == 8
        assert aggregated.error_requests == 2
        assert aggregated.error_rate == 20.0
        assert aggregated.success_rate == 80.0
        assert aggregated.avg_latency_ms == 100.0
        
        print("✓ Metrics recording tests passed")

    @staticmethod
    async def test_logging_reporter():
        """Test logging reporter"""
        from apigateway.stats.reporter import (
            LoggingReporter,
            AggregatedMetrics,
            MetricsCollector,
            StatsConfig,
        )
        
        reporter = LoggingReporter()
        
        aggregated = AggregatedMetrics()
        metrics = RequestMetrics(
            request_id="test",
            route_name="test",
            method="GET",
            path="/test",
            status_code=200,
            start_time=time.time() - 0.1,
            end_time=time.time(),
            latency_ms=50.0,
        )
        aggregated.record(metrics)
        
        await reporter.report(aggregated, "apigateway")
        
        config = StatsConfig(enabled=True, report_interval_seconds=1.0)
        collector = MetricsCollector(config)
        collector.add_reporter(reporter)
        
        await collector.collect(metrics)
        
        assert collector.aggregated_metrics.total_requests == 1
        
        print("✓ Logging reporter tests passed")


async def run_all_tests():
    """Run all tests"""
    print("=" * 60)
    print("API Gateway Test Suite")
    print("=" * 60)
    
    print("\n[1] Testing Config Module...")
    TestConfigModule.test_config_schema()
    TestConfigModule.test_config_loader()
    
    print("\n[2] Testing Middleware Module...")
    TestMiddlewareModule.test_base_middleware()
    await TestMiddlewareModule.test_middleware_chain()
    
    print("\n[3] Testing Circuit Breaker...")
    await TestCircuitBreaker.test_circuit_breaker_states()
    
    print("\n[4] Testing Rate Limiter...")
    await TestRateLimiter.test_token_bucket()
    await TestRateLimiter.test_leaky_bucket()
    
    print("\n[5] Testing Retry...")
    await TestRetry.test_backoff_strategies()
    await TestRetry.test_retry_policy()
    
    print("\n[6] Testing Router...")
    TestRouter.test_target_url()
    TestRouter.test_route_matching()
    
    print("\n[7] Testing Stats...")
    TestStats.test_metrics_recording()
    await TestStats.test_logging_reporter()
    
    print("\n" + "=" * 60)
    print("All tests passed!")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(run_all_tests())
