import asyncio
import logging
import signal
from copy import deepcopy
from typing import Any, Dict, List, Optional, Set
from aiohttp import web

from apigateway.config.schema import GatewayConfig, RouteConfig
from apigateway.config.loader import ConfigLoader
from apigateway.middleware.chain import MiddlewareChain
from apigateway.middleware.timeout import TimeoutMiddleware, cancel_all_pending_requests
from apigateway.middleware.circuitbreaker import CircuitBreakerMiddleware
from apigateway.middleware.ratelimiter import RateLimiterMiddleware
from apigateway.middleware.retry import RetryMiddleware
from apigateway.stats.reporter import MetricsCollector, LoggingReporter, StatsMiddleware
from apigateway.router.router import Router, RouteMatch

logger = logging.getLogger(__name__)


class APIGatewayServer:
    def __init__(self, config_path: str):
        self._config_path = config_path
        self._config_loader = ConfigLoader(config_path)
        self._config: Optional[GatewayConfig] = None
        self._router = Router()
        self._global_middleware_chain = MiddlewareChain()
        self._route_middleware_chains: Dict[str, MiddlewareChain] = {}
        self._circuit_breakers: Dict[str, CircuitBreakerMiddleware] = {}
        self._rate_limiters: Dict[str, RateLimiterMiddleware] = {}
        self._stats_middleware: Optional[StatsMiddleware] = None
        self._app: Optional[web.Application] = None
        self._runner: Optional[web.AppRunner] = None
        self._site: Optional[web.TCPSite] = None
        self._running = False
        self._shutdown_event: Optional[asyncio.Event] = None
        self._healthy: bool = True
        self._ready: bool = False

    @property
    def config(self) -> Optional[GatewayConfig]:
        return self._config

    @property
    def router(self) -> Router:
        return self._router

    @property
    def app(self) -> Optional[web.Application]:
        return self._app

    def _setup_logging(self):
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        )
        logging.getLogger("aiohttp.access").setLevel(logging.WARNING)

    def _load_config(self):
        self._config = self._config_loader.load_config()
        logger.info(f"Loaded gateway configuration from {self._config_path}")

    def _setup_routes(self):
        self._router.clear_routes()
        self._router.add_routes(self._config.routes)
        logger.info(f"Setup {len(self._config.routes)} routes")

    def _setup_middlewares(self):
        self._global_middleware_chain.clear()
        self._route_middleware_chains.clear()
        self._circuit_breakers.clear()
        self._rate_limiters.clear()

        if self._config.stats and self._config.stats.enabled:
            collector = MetricsCollector(self._config.stats)
            collector.add_reporter(LoggingReporter())
            self._stats_middleware = StatsMiddleware(self._config.stats, collector)
            self._global_middleware_chain.add(self._stats_middleware)
            logger.info("Added stats middleware (global)")

        if self._config.global_timeout and self._config.global_timeout.enabled:
            timeout_middleware = TimeoutMiddleware(self._config.global_timeout)
            self._global_middleware_chain.add(timeout_middleware)
            logger.info("Added timeout middleware (global)")

        if self._config.global_circuit_breaker and self._config.global_circuit_breaker.enabled:
            cb_middleware = CircuitBreakerMiddleware(self._config.global_circuit_breaker, "global")
            self._global_middleware_chain.add(cb_middleware)
            self._circuit_breakers["global"] = cb_middleware
            logger.info("Added circuit breaker middleware (global)")

        if self._config.global_rate_limiter and self._config.global_rate_limiter.enabled:
            rl_middleware = RateLimiterMiddleware(self._config.global_rate_limiter)
            self._global_middleware_chain.add(rl_middleware)
            self._rate_limiters["global"] = rl_middleware
            logger.info("Added rate limiter middleware (global)")

        if self._config.global_retry and self._config.global_retry.enabled:
            retry_middleware = RetryMiddleware(self._config.global_retry)
            self._global_middleware_chain.add(retry_middleware)
            logger.info("Added retry middleware (global)")

        for route_config in self._config.routes:
            route_chain = MiddlewareChain()
            
            if route_config.timeout and route_config.timeout.enabled:
                route_chain.add(TimeoutMiddleware(route_config.timeout))
                logger.info(f"Added timeout middleware for route: {route_config.name}")
            
            if route_config.circuit_breaker and route_config.circuit_breaker.enabled:
                cb_middleware = CircuitBreakerMiddleware(route_config.circuit_breaker, route_config.name)
                route_chain.add(cb_middleware)
                self._circuit_breakers[route_config.name] = cb_middleware
                logger.info(f"Added circuit breaker middleware for route: {route_config.name}")
            
            if route_config.rate_limiter and route_config.rate_limiter.enabled:
                rl_middleware = RateLimiterMiddleware(route_config.rate_limiter)
                route_chain.add(rl_middleware)
                self._rate_limiters[route_config.name] = rl_middleware
                logger.info(f"Added rate limiter middleware for route: {route_config.name}")
            
            if route_config.retry and route_config.retry.enabled:
                route_chain.add(RetryMiddleware(route_config.retry))
                logger.info(f"Added retry middleware for route: {route_config.name}")
            
            if route_chain.middleware_count > 0:
                self._route_middleware_chains[route_config.name] = route_chain

        logger.info(f"Setup global middleware chain with {self._global_middleware_chain.middleware_count} middlewares")
        logger.info(f"Setup {len(self._route_middleware_chains)} route-specific middleware chains")

    async def _handle_health(self, request: web.Request) -> web.Response:
        status = "healthy" if self._healthy else "unhealthy"
        return web.Response(
            status=200 if self._healthy else 503,
            text=f"Status: {status}",
            content_type="text/plain"
        )

    async def _handle_ready(self, request: web.Request) -> web.Response:
        if self._ready:
            return web.Response(
                status=200,
                text="Status: ready",
                content_type="text/plain"
            )
        else:
            return web.Response(
                status=503,
                text="Status: not ready",
                content_type="text/plain"
            )

    async def _handle_status(self, request: web.Request) -> web.Response:
        import json
        status_info = {
            "healthy": self._healthy,
            "ready": self._ready,
            "running": self._running,
            "in_flight_requests": self._router.in_flight_count,
            "is_closing": self._router.is_closing,
        }
        return web.Response(
            status=200,
            text=json.dumps(status_info, indent=2),
            content_type="application/json"
        )

    def _setup_app(self):
        self._app = web.Application()
        self._app["gateway_server"] = self
        
        self._app.router.add_route("GET", "/health", self._handle_health)
        self._app.router.add_route("HEAD", "/health", self._handle_health)
        self._app.router.add_route("GET", "/ready", self._handle_ready)
        self._app.router.add_route("HEAD", "/ready", self._handle_ready)
        self._app.router.add_route("GET", "/status", self._handle_status)
        
        self._app.router.add_route("*", "/{tail:.*}", self._handle_request)

    async def _handle_request(self, request: web.Request) -> web.Response:
        path = request.path
        method = request.method

        route_match = self._router.match(path, method)

        if not route_match:
            logger.warning(f"No route found for {method} {path}")
            return web.Response(
                status=404,
                text="Not Found",
                content_type="text/plain"
            )

        route = route_match.route
        route_config = route.route_config

        async def final_handler(req: web.Request) -> web.Response:
            return await self._router.forward(req, route_match, req.get("gateway_context"))

        handler = final_handler

        if route_config.name in self._route_middleware_chains:
            route_chain = self._route_middleware_chains[route_config.name]
            handler = route_chain.create_handler(handler, route_config)

        if self._global_middleware_chain.middleware_count > 0:
            handler = self._global_middleware_chain.create_handler(handler, route_config)

        return await handler(request)

    def _on_config_change(self, new_config: GatewayConfig):
        loop = asyncio.get_event_loop()
        if loop.is_running():
            asyncio.run_coroutine_threadsafe(
                self._async_on_config_change(new_config),
                loop
            )
        else:
            import asyncio
            asyncio.run(self._async_on_config_change(new_config))

    async def _async_on_config_change(self, new_config: GatewayConfig):
        logger.info("Configuration changed, reloading...")
        
        old_config = self._config
        old_routes = {r.name: r for r in self._router.routes}
        old_route_chains = dict(self._route_middleware_chains)
        old_circuit_breakers = dict(self._circuit_breakers)
        old_rate_limiters = dict(self._rate_limiters)
        
        try:
            self._config = new_config
            
            self._update_routes(new_config, old_routes)
            
            await self._update_global_middlewares(new_config)
            
            await self._update_route_middlewares(new_config, old_route_chains, old_circuit_breakers, old_rate_limiters)
            
            logger.info("Configuration reloaded successfully")
            
        except Exception as e:
            logger.error(f"Failed to reload configuration, rolling back: {e}")
            
            self._config = old_config
            
            self._router.clear_routes()
            for route in old_routes.values():
                self._router.add_route(route.route_config)
            
            self._route_middleware_chains = old_route_chains
            self._circuit_breakers = old_circuit_breakers
            self._rate_limiters = old_rate_limiters
            
            logger.warning("Configuration rolled back to previous version")
            raise

    def _update_routes(self, new_config: GatewayConfig, old_routes: Dict[str, Any]):
        new_route_names = {rc.name for rc in new_config.routes}
        old_route_names = set(old_routes.keys())
        
        removed_routes = old_route_names - new_route_names
        for route_name in removed_routes:
            self._router.remove_route(route_name)
            logger.info(f"Removed route: {route_name}")
        
        for route_config in new_config.routes:
            if route_config.name in old_routes:
                old_route = old_routes[route_config.name]
                if (old_route.route_config.path != route_config.path or
                    old_route.route_config.target_url != route_config.target_url or
                    old_route.route_config.methods != route_config.methods or
                    old_route.route_config.strip_prefix != route_config.strip_prefix):
                    self._router.remove_route(route_config.name)
                    self._router.add_route(route_config)
                    logger.info(f"Updated route: {route_config.name}")
            else:
                self._router.add_route(route_config)
                logger.info(f"Added route: {route_config.name}")

    async def _update_global_middlewares(self, new_config: GatewayConfig):
        new_chain = MiddlewareChain()
        
        if new_config.stats and new_config.stats.enabled:
            if self._stats_middleware is not None:
                self._stats_middleware.update_config(new_config.stats)
                new_chain.add(self._stats_middleware)
                logger.info("Updated stats middleware (global)")
            else:
                collector = MetricsCollector(new_config.stats)
                collector.add_reporter(LoggingReporter())
                self._stats_middleware = StatsMiddleware(new_config.stats, collector)
                new_chain.add(self._stats_middleware)
                logger.info("Added stats middleware (global)")
                await self._stats_middleware.start()
        
        if new_config.global_timeout and new_config.global_timeout.enabled:
            found = False
            for mw in self._global_middleware_chain.get_middlewares():
                if mw.name == "timeout":
                    mw.update_config(new_config.global_timeout)
                    new_chain.add(mw)
                    found = True
                    logger.info("Updated timeout middleware (global)")
                    break
            if not found:
                new_chain.add(TimeoutMiddleware(new_config.global_timeout))
                logger.info("Added timeout middleware (global)")
        
        if new_config.global_circuit_breaker and new_config.global_circuit_breaker.enabled:
            if "global" in self._circuit_breakers:
                cb_mw = self._circuit_breakers["global"]
                cb_mw.update_config(new_config.global_circuit_breaker)
                new_chain.add(cb_mw)
                logger.info("Updated circuit breaker middleware (global)")
            else:
                cb_mw = CircuitBreakerMiddleware(new_config.global_circuit_breaker, "global")
                new_chain.add(cb_mw)
                self._circuit_breakers["global"] = cb_mw
                logger.info("Added circuit breaker middleware (global)")
        
        if new_config.global_rate_limiter and new_config.global_rate_limiter.enabled:
            if "global" in self._rate_limiters:
                rl_mw = self._rate_limiters["global"]
                rl_mw.update_config(new_config.global_rate_limiter)
                new_chain.add(rl_mw)
                logger.info("Updated rate limiter middleware (global)")
            else:
                rl_mw = RateLimiterMiddleware(new_config.global_rate_limiter)
                new_chain.add(rl_mw)
                self._rate_limiters["global"] = rl_mw
                logger.info("Added rate limiter middleware (global)")
        
        if new_config.global_retry and new_config.global_retry.enabled:
            found = False
            for mw in self._global_middleware_chain.get_middlewares():
                if mw.name == "retry":
                    mw.update_config(new_config.global_retry)
                    new_chain.add(mw)
                    found = True
                    logger.info("Updated retry middleware (global)")
                    break
            if not found:
                new_chain.add(RetryMiddleware(new_config.global_retry))
                logger.info("Added retry middleware (global)")
        
        self._global_middleware_chain = new_chain
        logger.info(f"Updated global middleware chain with {new_chain.middleware_count} middlewares")

    async def _update_route_middlewares(
        self,
        new_config: GatewayConfig,
        old_route_chains: Dict[str, MiddlewareChain],
        old_circuit_breakers: Dict[str, CircuitBreakerMiddleware],
        old_rate_limiters: Dict[str, RateLimiterMiddleware],
    ):
        new_route_names = {rc.name for rc in new_config.routes}
        old_route_names = set(old_route_chains.keys())
        
        removed_routes = old_route_names - new_route_names
        for route_name in removed_routes:
            self._route_middleware_chains.pop(route_name, None)
            self._circuit_breakers.pop(route_name, None)
            self._rate_limiters.pop(route_name, None)
            logger.info(f"Removed middlewares for route: {route_name}")
        
        for route_config in new_config.routes:
            route_name = route_config.name
            has_middlewares = False
            
            if route_config.timeout or route_config.circuit_breaker or \
               route_config.rate_limiter or route_config.retry:
                
                if route_name in old_route_chains:
                    old_chain = old_route_chains[route_name]
                    new_chain = MiddlewareChain()
                    
                    if route_config.timeout and route_config.timeout.enabled:
                        found = False
                        for mw in old_chain.get_middlewares():
                            if mw.name == "timeout":
                                mw.update_config(route_config.timeout)
                                new_chain.add(mw)
                                found = True
                                logger.info(f"Updated timeout middleware for route: {route_name}")
                                break
                        if not found:
                            new_chain.add(TimeoutMiddleware(route_config.timeout))
                            logger.info(f"Added timeout middleware for route: {route_name}")
                    
                    if route_config.circuit_breaker and route_config.circuit_breaker.enabled:
                        if route_name in old_circuit_breakers:
                            cb_mw = old_circuit_breakers[route_name]
                            cb_mw.update_config(route_config.circuit_breaker)
                            new_chain.add(cb_mw)
                            self._circuit_breakers[route_name] = cb_mw
                            logger.info(f"Updated circuit breaker middleware for route: {route_name}")
                        else:
                            cb_mw = CircuitBreakerMiddleware(route_config.circuit_breaker, route_name)
                            new_chain.add(cb_mw)
                            self._circuit_breakers[route_name] = cb_mw
                            logger.info(f"Added circuit breaker middleware for route: {route_name}")
                    
                    if route_config.rate_limiter and route_config.rate_limiter.enabled:
                        if route_name in old_rate_limiters:
                            rl_mw = old_rate_limiters[route_name]
                            rl_mw.update_config(route_config.rate_limiter)
                            new_chain.add(rl_mw)
                            self._rate_limiters[route_name] = rl_mw
                            logger.info(f"Updated rate limiter middleware for route: {route_name}")
                        else:
                            rl_mw = RateLimiterMiddleware(route_config.rate_limiter)
                            new_chain.add(rl_mw)
                            self._rate_limiters[route_name] = rl_mw
                            logger.info(f"Added rate limiter middleware for route: {route_name}")
                    
                    if route_config.retry and route_config.retry.enabled:
                        found = False
                        for mw in old_chain.get_middlewares():
                            if mw.name == "retry":
                                mw.update_config(route_config.retry)
                                new_chain.add(mw)
                                found = True
                                logger.info(f"Updated retry middleware for route: {route_name}")
                                break
                        if not found:
                            new_chain.add(RetryMiddleware(route_config.retry))
                            logger.info(f"Added retry middleware for route: {route_name}")
                    
                    if new_chain.middleware_count > 0:
                        self._route_middleware_chains[route_name] = new_chain
                        has_middlewares = True
                else:
                    new_chain = MiddlewareChain()
                    
                    if route_config.timeout and route_config.timeout.enabled:
                        new_chain.add(TimeoutMiddleware(route_config.timeout))
                        logger.info(f"Added timeout middleware for route: {route_name}")
                    
                    if route_config.circuit_breaker and route_config.circuit_breaker.enabled:
                        cb_mw = CircuitBreakerMiddleware(route_config.circuit_breaker, route_name)
                        new_chain.add(cb_mw)
                        self._circuit_breakers[route_name] = cb_mw
                        logger.info(f"Added circuit breaker middleware for route: {route_name}")
                    
                    if route_config.rate_limiter and route_config.rate_limiter.enabled:
                        rl_mw = RateLimiterMiddleware(route_config.rate_limiter)
                        new_chain.add(rl_mw)
                        self._rate_limiters[route_name] = rl_mw
                        logger.info(f"Added rate limiter middleware for route: {route_name}")
                    
                    if route_config.retry and route_config.retry.enabled:
                        new_chain.add(RetryMiddleware(route_config.retry))
                        logger.info(f"Added retry middleware for route: {route_name}")
                    
                    if new_chain.middleware_count > 0:
                        self._route_middleware_chains[route_name] = new_chain
                        has_middlewares = True
            
            if not has_middlewares and route_name in self._route_middleware_chains:
                self._route_middleware_chains.pop(route_name, None)
                self._circuit_breakers.pop(route_name, None)
                self._rate_limiters.pop(route_name, None)
                logger.info(f"Removed middlewares for route (disabled): {route_name}")
        
        logger.info(f"Updated {len(self._route_middleware_chains)} route-specific middleware chains")

    async def start(self):
        self._setup_logging()
        logger.info("Starting API Gateway Server...")

        self._healthy = True
        self._ready = False

        self._load_config()
        self._setup_routes()
        self._setup_middlewares()
        self._setup_app()

        self._config_loader.add_change_callback(self._on_config_change)
        
        loop = asyncio.get_event_loop()
        self._config_loader.start_hot_reload(loop)

        if self._stats_middleware:
            await self._stats_middleware.start()

        self._runner = web.AppRunner(self._app)
        await self._runner.setup()

        server_config = self._config.server
        self._site = web.TCPSite(
            self._runner,
            host=server_config.host,
            port=server_config.port,
        )
        await self._site.start()

        self._running = True
        self._ready = True
        self._shutdown_event = asyncio.Event()

        logger.info(f"API Gateway Server started on {server_config.host}:{server_config.port}")
        logger.info(f"Press Ctrl+C to stop")

    async def wait_for_shutdown(self):
        if self._shutdown_event:
            await self._shutdown_event.wait()

    async def stop(self):
        if not self._running:
            return

        logger.info("Stopping API Gateway Server...")

        self._ready = False

        self._config_loader.stop_hot_reload()

        if self._stats_middleware:
            await self._stats_middleware.stop()

        await self._router.close()

        if self._runner:
            await self._runner.cleanup()

        self._running = False
        self._healthy = False

        if self._shutdown_event:
            self._shutdown_event.set()

        logger.info("API Gateway Server stopped")


async def run_server(config_path: str):
    server = APIGatewayServer(config_path)
    
    loop = asyncio.get_event_loop()
    
    async def handle_signal():
        await server.stop()
    
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(
            sig,
            lambda: asyncio.create_task(handle_signal())
        )
    
    await server.start()
    await server.wait_for_shutdown()


def main():
    import argparse
    
    parser = argparse.ArgumentParser(description="API Gateway Server")
    parser.add_argument(
        "-c", "--config",
        default="config.yaml",
        help="Path to configuration file (default: config.yaml)"
    )
    parser.add_argument(
        "-v", "--verbose",
        action="store_true",
        help="Enable verbose logging"
    )
    
    args = parser.parse_args()
    
    if args.verbose:
        logging.basicConfig(
            level=logging.DEBUG,
            format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        )
    
    try:
        asyncio.run(run_server(args.config))
    except KeyboardInterrupt:
        logger.info("Received keyboard interrupt, shutting down...")


if __name__ == "__main__":
    main()
