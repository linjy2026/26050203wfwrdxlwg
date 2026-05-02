import asyncio
import logging
import signal
from typing import Dict, Optional
from aiohttp import web

from apigateway.config.schema import GatewayConfig, RouteConfig
from apigateway.config.loader import ConfigLoader
from apigateway.middleware.chain import MiddlewareChain
from apigateway.middleware.timeout import TimeoutMiddleware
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

    def _setup_app(self):
        self._app = web.Application()
        self._app["gateway_server"] = self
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
        logger.info("Configuration changed, reloading...")
        self._config = new_config
        self._setup_routes()
        self._setup_middlewares()
        logger.info("Configuration reloaded successfully")

    async def start(self):
        self._setup_logging()
        logger.info("Starting API Gateway Server...")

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

        self._config_loader.stop_hot_reload()

        if self._stats_middleware:
            await self._stats_middleware.stop()

        await self._router.close()

        if self._runner:
            await self._runner.cleanup()

        self._running = False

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
