#!/usr/bin/env python3
"""Test script to verify all fixes are applied correctly."""

import sys
sys.path.insert(0, '.')

def test_imports():
    """Test that all modules can be imported."""
    print("Testing imports...")
    
    # Config module
    from apigateway.config.schema import (
        ServerConfig, CircuitBreakerConfig, RateLimiterConfig, 
        RetryConfig, TimeoutConfig, StatsConfig, RouteConfig, GatewayConfig,
        RateLimitAlgorithm, RetryBackoffAlgorithm
    )
    print("  - config.schema: OK")
    
    from apigateway.config.loader import ConfigLoader, ConfigObserver
    print("  - config.loader: OK")
    
    # Middleware module
    from apigateway.middleware.base import (
        BaseMiddleware, SimpleMiddleware, MiddlewareType, GatewayContext
    )
    print("  - middleware.base: OK")
    
    from apigateway.middleware.chain import MiddlewareChain
    print("  - middleware.chain: OK")
    
    from apigateway.middleware.timeout import TimeoutMiddleware, ConnectTimeoutMiddleware, cancel_all_pending_requests
    print("  - middleware.timeout: OK")
    
    from apigateway.middleware.circuitbreaker import (
        CircuitBreaker, CircuitState, CircuitBreakerMiddleware, CircuitMetrics
    )
    print("  - middleware.circuitbreaker: OK")
    
    from apigateway.middleware.ratelimiter import (
        TokenBucketRateLimiter, LeakyBucketRateLimiter, 
        RateLimiterRegistry, RateLimiterMiddleware
    )
    print("  - middleware.ratelimiter: OK")
    
    from apigateway.middleware.retry import (
        FixedBackoff, ExponentialBackoff, LinearBackoff,
        RetryPolicy, RetryMiddleware, SAFE_METHODS, IDEMPOTENT_METHODS
    )
    print("  - middleware.retry: OK")
    
    # Router module
    from apigateway.router.router import (
        TargetURL, Route, RouteMatch, Router
    )
    print("  - router.router: OK")
    
    # Stats module
    from apigateway.stats.reporter import (
        RequestMetrics, AggregatedMetrics, MetricsReporter,
        LoggingReporter, MetricsCollector, StatsMiddleware
    )
    print("  - stats.reporter: OK")
    
    # Server module
    from apigateway.server import APIGatewayServer, run_server
    print("  - server: OK")
    
    print("\nAll imports successful!")
    return True

def test_circuit_breaker_fix():
    """Test circuit breaker half-open state fix."""
    print("\nTesting circuit breaker fix...")
    
    from apigateway.middleware.circuitbreaker import CircuitBreaker, CircuitState, CircuitBreakerConfig
    
    config = CircuitBreakerConfig(
        error_threshold_percentage=50.0,
        request_volume_threshold=5,
        sleep_window_seconds=0.1,
        half_open_max_requests=3,
    )
    
    cb = CircuitBreaker(config, "test")
    
    # Test initial state
    assert cb.state == CircuitState.CLOSED, "Initial state should be CLOSED"
    print("  - Initial state: CLOSED")
    
    # Test half-open state tracking
    import asyncio
    
    async def test_half_open():
        # First, trigger OPEN state
        for _ in range(5):
            await cb.record_failure(500)
        
        assert cb.state == CircuitState.OPEN, "Should be OPEN after failures"
        print("  - After 5 failures: OPEN")
        
        # Wait for sleep window
        await asyncio.sleep(0.15)
        
        # Should now allow half-open probes
        for i in range(3):
            can_execute = await cb.can_execute()
            assert can_execute, f"Should allow half-open probe {i+1}"
        
        # Record all successes
        for _ in range(2):
            await cb.record_success()
        
        # After 2 successes, should still be HALF_OPEN (waiting for 3rd)
        assert cb.state == CircuitState.HALF_OPEN, "Should still be HALF_OPEN after 2 successes"
        print("  - After 2/3 successes: HALF_OPEN")
        
        # Record 3rd success
        await cb.record_success()
        
        # Now should be CLOSED
        assert cb.state == CircuitState.CLOSED, "Should be CLOSED after all 3 successes"
        print("  - After 3/3 successes: CLOSED")
        
        # Test failure in half-open
        # Re-open circuit first
        for _ in range(5):
            await cb.record_failure(500)
        assert cb.state == CircuitState.OPEN
        
        await asyncio.sleep(0.15)
        
        # Allow one probe
        await cb.can_execute()
        
        # Record a failure
        await cb.record_failure(500)
        
        # Should immediately be OPEN
        assert cb.state == CircuitState.OPEN, "Should be OPEN immediately after half-open failure"
        print("  - After half-open failure: OPEN (immediate)")
    
    asyncio.run(test_half_open())
    print("\nCircuit breaker fix verified!")
    return True

def test_retry_idempotency_fix():
    """Test retry idempotency fix."""
    print("\nTesting retry idempotency fix...")
    
    from apigateway.middleware.retry import (
        RetryPolicy, RetryConfig, RetryBackoffAlgorithm,
        SAFE_METHODS, IDEMPOTENT_METHODS
    )
    
    # Verify constants
    assert "GET" in SAFE_METHODS
    assert "HEAD" in SAFE_METHODS
    assert "POST" not in SAFE_METHODS
    assert "PATCH" not in SAFE_METHODS
    print("  - SAFE_METHODS: GET, HEAD, OPTIONS, TRACE")
    
    assert "GET" in IDEMPOTENT_METHODS
    assert "PUT" in IDEMPOTENT_METHODS
    assert "DELETE" in IDEMPOTENT_METHODS
    assert "POST" not in IDEMPOTENT_METHODS
    assert "PATCH" not in IDEMPOTENT_METHODS
    print("  - IDEMPOTENT_METHODS: GET, HEAD, PUT, DELETE, OPTIONS, TRACE")
    
    # Verify default config
    config = RetryConfig()
    assert config.retryable_methods == ["GET", "HEAD"], \
        f"Default retryable_methods should be [GET, HEAD], got {config.retryable_methods}"
    print("  - Default retryable_methods: ['GET', 'HEAD']")
    
    # Test should_retry logic
    policy = RetryPolicy(config)
    
    # Test exception handling for non-idempotent methods
    class MockResponse:
        def __init__(self, status):
            self.status = status
    
    # POST with exception should NOT retry
    should_retry = policy.should_retry(
        attempt=1,
        response=None,
        exception=Exception("Network error"),
        method="POST"
    )
    assert not should_retry, "POST should not retry on exception"
    print("  - POST on exception: should_retry = False (correct!)")
    
    # PATCH with exception should NOT retry
    should_retry = policy.should_retry(
        attempt=1,
        response=None,
        exception=Exception("Network error"),
        method="PATCH"
    )
    assert not should_retry, "PATCH should not retry on exception"
    print("  - PATCH on exception: should_retry = False (correct!)")
    
    # GET with exception should retry (if in retryable_methods)
    should_retry = policy.should_retry(
        attempt=1,
        response=None,
        exception=Exception("Network error"),
        method="GET"
    )
    assert should_retry, "GET should retry on exception"
    print("  - GET on exception: should_retry = True (correct!)")
    
    print("\nRetry idempotency fix verified!")
    return True

def test_defaults():
    """Test default configurations."""
    print("\nTesting default configurations...")
    
    from apigateway.config.schema import RetryConfig
    
    config = RetryConfig()
    
    print(f"  - max_attempts: {config.max_attempts}")
    print(f"  - backoff_algorithm: {config.backoff_algorithm.value}")
    print(f"  - retryable_methods: {config.retryable_methods}")
    print(f"  - retryable_status_codes: {config.retryable_status_codes}")
    
    assert config.retryable_methods == ["GET", "HEAD"], \
        "Default retryable_methods should be safer now"
    
    print("\nDefault configurations verified!")
    return True

def main():
    """Run all tests."""
    print("=" * 60)
    print("Testing All Bug Fixes")
    print("=" * 60)
    
    all_passed = True
    
    try:
        test_imports()
    except Exception as e:
        print(f"  FAILED: {e}")
        all_passed = False
    
    try:
        test_circuit_breaker_fix()
    except Exception as e:
        print(f"  FAILED: {e}")
        import traceback
        traceback.print_exc()
        all_passed = False
    
    try:
        test_retry_idempotency_fix()
    except Exception as e:
        print(f"  FAILED: {e}")
        import traceback
        traceback.print_exc()
        all_passed = False
    
    try:
        test_defaults()
    except Exception as e:
        print(f"  FAILED: {e}")
        all_passed = False
    
    print("\n" + "=" * 60)
    if all_passed:
        print("ALL TESTS PASSED!")
    else:
        print("SOME TESTS FAILED!")
    print("=" * 60)
    
    return all_passed

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
