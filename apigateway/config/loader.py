import asyncio
import logging
from pathlib import Path
from typing import Dict, List, Optional, Any, Callable, TypeVar
from dataclasses import fields

import yaml
from watchdog.events import FileSystemEventHandler, FileSystemEvent
from watchdog.observers import Observer

from apigateway.config.schema import (
    GatewayConfig,
    ServerConfig,
    RouteConfig,
    CircuitBreakerConfig,
    RateLimiterConfig,
    RetryConfig,
    TimeoutConfig,
    StatsConfig,
    RateLimitAlgorithm,
    RetryBackoffAlgorithm,
)

T = TypeVar("T")

logger = logging.getLogger(__name__)


class ConfigObserver(FileSystemEventHandler):
    def __init__(self, config_loader: "ConfigLoader"):
        self.config_loader = config_loader
        self._loop: Optional[asyncio.AbstractEventLoop] = None

    def set_event_loop(self, loop: asyncio.AbstractEventLoop):
        self._loop = loop

    def on_modified(self, event: FileSystemEvent):
        if event.is_directory:
            return
        if str(self.config_loader.config_path) in event.src_path:
            logger.info(f"Config file changed: {event.src_path}")
            if self._loop and self._loop.is_running():
                asyncio.run_coroutine_threadsafe(
                    self.config_loader.reload_config(),
                    self._loop
                )
            else:
                import asyncio
                asyncio.run(self.config_loader.reload_config())


class ConfigLoader:
    def __init__(self, config_path: str):
        self.config_path = Path(config_path)
        self._config: Optional[GatewayConfig] = None
        self._observer: Optional[Observer] = None
        self._config_observer: Optional[ConfigObserver] = None
        self._change_callbacks: List[Callable[[GatewayConfig], Any]] = []

    def add_change_callback(self, callback: Callable[[GatewayConfig], Any]):
        self._change_callbacks.append(callback)

    def _notify_change(self, new_config: GatewayConfig):
        for callback in self._change_callbacks:
            try:
                callback(new_config)
            except Exception as e:
                logger.error(f"Error in config change callback: {e}")

    def load_config(self) -> GatewayConfig:
        logger.info(f"Loading config from {self.config_path}")
        with open(self.config_path, "r", encoding="utf-8") as f:
            config_dict = yaml.safe_load(f) or {}
        
        self._config = self._parse_gateway_config(config_dict)
        logger.info("Config loaded successfully")
        return self._config

    async def reload_config(self) -> GatewayConfig:
        logger.info("Reloading configuration...")
        try:
            new_config = self.load_config()
            self._notify_change(new_config)
            logger.info("Configuration reloaded successfully")
            return new_config
        except Exception as e:
            logger.error(f"Failed to reload config: {e}")
            raise

    def start_hot_reload(self, loop: Optional[asyncio.AbstractEventLoop] = None):
        if self._observer and self._observer.is_alive():
            return
        
        self._config_observer = ConfigObserver(self)
        if loop:
            self._config_observer.set_event_loop(loop)
        
        self._observer = Observer()
        self._observer.schedule(
            self._config_observer,
            str(self.config_path.parent),
            recursive=False
        )
        self._observer.start()
        logger.info(f"Started hot reload observer for {self.config_path}")

    def stop_hot_reload(self):
        if self._observer:
            self._observer.stop()
            self._observer.join()
            logger.info("Stopped hot reload observer")

    def get_config(self) -> GatewayConfig:
        if self._config is None:
            self.load_config()
        return self._config

    def _parse_gateway_config(self, config_dict: Dict[str, Any]) -> GatewayConfig:
        server_config = self._parse_server_config(config_dict.get("server", {}))
        
        routes = []
        for route_dict in config_dict.get("routes", []):
            routes.append(self._parse_route_config(route_dict))
        
        global_circuit_breaker = self._parse_circuit_breaker_config(config_dict.get("global_circuit_breaker"))
        global_rate_limiter = self._parse_rate_limiter_config(config_dict.get("global_rate_limiter"))
        global_retry = self._parse_retry_config(config_dict.get("global_retry"))
        global_timeout = self._parse_timeout_config(config_dict.get("global_timeout"))
        stats = self._parse_stats_config(config_dict.get("stats"))
        
        return GatewayConfig(
            server=server_config,
            routes=routes,
            global_circuit_breaker=global_circuit_breaker,
            global_rate_limiter=global_rate_limiter,
            global_retry=global_retry,
            global_timeout=global_timeout,
            stats=stats,
        )

    def _parse_server_config(self, config_dict: Dict[str, Any]) -> ServerConfig:
        return self._dataclass_from_dict(ServerConfig, config_dict)

    def _parse_route_config(self, config_dict: Dict[str, Any]) -> RouteConfig:
        name = config_dict.get("name", "")
        path = config_dict.get("path", "/")
        target_url = config_dict.get("target_url", "")
        methods = config_dict.get("methods", ["GET", "POST", "PUT", "DELETE", "PATCH"])
        strip_prefix = config_dict.get("strip_prefix", False)
        
        circuit_breaker = self._parse_circuit_breaker_config(config_dict.get("circuit_breaker"))
        rate_limiter = self._parse_rate_limiter_config(config_dict.get("rate_limiter"))
        retry = self._parse_retry_config(config_dict.get("retry"))
        timeout = self._parse_timeout_config(config_dict.get("timeout"))
        
        return RouteConfig(
            name=name,
            path=path,
            target_url=target_url,
            methods=methods,
            strip_prefix=strip_prefix,
            circuit_breaker=circuit_breaker,
            rate_limiter=rate_limiter,
            retry=retry,
            timeout=timeout,
        )

    def _parse_circuit_breaker_config(self, config_dict: Optional[Dict[str, Any]]) -> Optional[CircuitBreakerConfig]:
        if config_dict is None:
            return None
        return self._dataclass_from_dict(CircuitBreakerConfig, config_dict)

    def _parse_rate_limiter_config(self, config_dict: Optional[Dict[str, Any]]) -> Optional[RateLimiterConfig]:
        if config_dict is None:
            return None
        if "algorithm" in config_dict:
            config_dict["algorithm"] = RateLimitAlgorithm(config_dict["algorithm"])
        return self._dataclass_from_dict(RateLimiterConfig, config_dict)

    def _parse_retry_config(self, config_dict: Optional[Dict[str, Any]]) -> Optional[RetryConfig]:
        if config_dict is None:
            return None
        if "backoff_algorithm" in config_dict:
            config_dict["backoff_algorithm"] = RetryBackoffAlgorithm(config_dict["backoff_algorithm"])
        return self._dataclass_from_dict(RetryConfig, config_dict)

    def _parse_timeout_config(self, config_dict: Optional[Dict[str, Any]]) -> Optional[TimeoutConfig]:
        if config_dict is None:
            return None
        return self._dataclass_from_dict(TimeoutConfig, config_dict)

    def _parse_stats_config(self, config_dict: Optional[Dict[str, Any]]) -> Optional[StatsConfig]:
        if config_dict is None:
            return None
        return self._dataclass_from_dict(StatsConfig, config_dict)

    def _dataclass_from_dict(self, cls: type[T], data: Dict[str, Any]) -> T:
        field_set = {f.name for f in fields(cls)}
        filtered_data = {k: v for k, v in data.items() if k in field_set}
        return cls(**filtered_data)
