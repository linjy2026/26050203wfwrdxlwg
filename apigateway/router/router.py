import asyncio
import logging
import re
from dataclasses import dataclass, field
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    List,
    Match,
    Optional,
    Pattern,
    Tuple,
)
from urllib.parse import urlparse, urlencode, quote
from aiohttp import web, ClientSession, ClientTimeout, ClientError

from apigateway.config.schema import RouteConfig
from apigateway.middleware.base import GatewayContext

logger = logging.getLogger(__name__)

DEFAULT_CLOSE_TIMEOUT_SECONDS = 30.0


@dataclass
class TargetURL:
    scheme: str
    host: str
    port: Optional[int]
    path: str
    query: Optional[str]

    @classmethod
    def parse(cls, url: str) -> "TargetURL":
        parsed = urlparse(url)
        port = parsed.port
        if port is None:
            if parsed.scheme == "http":
                port = 80
            elif parsed.scheme == "https":
                port = 443
        
        return cls(
            scheme=parsed.scheme,
            host=parsed.hostname or "",
            port=port,
            path=parsed.path or "/",
            query=parsed.query or None,
        )

    def build_url(self, path: Optional[str] = None, query: Optional[str] = None) -> str:
        use_path = path if path is not None else self.path
        use_query = query if query is not None else self.query
        
        port_str = ""
        if self.port:
            if (self.scheme == "http" and self.port != 80) or \
               (self.scheme == "https" and self.port != 443):
                port_str = f":{self.port}"
        
        url = f"{self.scheme}://{self.host}{port_str}{use_path}"
        
        if use_query:
            url += f"?{use_query}"
        
        return url


@dataclass
class Route:
    name: str
    path_pattern: Pattern
    path_template: str
    methods: List[str]
    target: TargetURL
    strip_prefix: bool
    route_config: RouteConfig

    def match(self, path: str, method: str) -> Optional[Tuple[Match, Dict[str, str]]]:
        if method.upper() not in self.methods:
            return None
        
        match = self.path_pattern.match(path)
        if not match:
            return None
        
        path_params = match.groupdict()
        return match, path_params

    def build_target_path(self, request_path: str, path_match: Match) -> str:
        target_path = self.target.path
        
        if self.strip_prefix:
            matched_prefix = path_match.group(0)
            if matched_prefix and request_path.startswith(matched_prefix):
                remaining_path = request_path[len(matched_prefix):]
                if remaining_path and not remaining_path.startswith("/"):
                    remaining_path = "/" + remaining_path
                if remaining_path:
                    if target_path.endswith("/"):
                        target_path = target_path.rstrip("/") + remaining_path
                    else:
                        target_path = target_path + remaining_path
        
        return target_path


@dataclass
class RouteMatch:
    route: Route
    path_match: Match
    path_params: Dict[str, str]


class Router:
    def __init__(self):
        self._routes: List[Route] = []
        self._named_routes: Dict[str, Route] = {}
        self._client_session: Optional[ClientSession] = None
        self._in_flight_requests: int = 0
        self._in_flight_lock = asyncio.Lock()
        self._in_flight_condition: Optional[asyncio.Condition] = None
        self._closing: bool = False

    def add_route(self, route_config: RouteConfig):
        path_pattern = self._compile_path_pattern(route_config.path)
        target_url = TargetURL.parse(route_config.target_url)
        
        route = Route(
            name=route_config.name,
            path_pattern=path_pattern,
            path_template=route_config.path,
            methods=route_config.methods,
            target=target_url,
            strip_prefix=route_config.strip_prefix,
            route_config=route_config,
        )
        
        self._routes.append(route)
        self._named_routes[route_config.name] = route
        logger.info(f"Added route: {route_config.name} -> {route_config.path} -> {route_config.target_url}")

    def add_routes(self, route_configs: List[RouteConfig]):
        for config in route_configs:
            self.add_route(config)

    def remove_route(self, name: str) -> bool:
        if name in self._named_routes:
            route = self._named_routes.pop(name)
            if route in self._routes:
                self._routes.remove(route)
            logger.info(f"Removed route: {name}")
            return True
        return False

    def clear_routes(self):
        self._routes.clear()
        self._named_routes.clear()
        logger.info("Cleared all routes")

    def match(self, path: str, method: str) -> Optional[RouteMatch]:
        for route in self._routes:
            result = route.match(path, method)
            if result:
                path_match, path_params = result
                return RouteMatch(
                    route=route,
                    path_match=path_match,
                    path_params=path_params,
                )
        return None

    def _compile_path_pattern(self, path_template: str) -> Pattern:
        pattern = re.sub(r"\{(\w+)\}", r"(?P<\1>[^/]+)", path_template)
        if pattern.endswith("/"):
            pattern = pattern.rstrip("/") + "(?:/(?P<_>.*))?"
        else:
            pattern = pattern + "(?:/(?P<_>.*))?"
        
        if not pattern.startswith("^"):
            pattern = "^" + pattern
        
        if not pattern.endswith("$"):
            pattern = pattern + "$"
        
        return re.compile(pattern)

    async def _increment_in_flight(self) -> bool:
        async with self._in_flight_lock:
            if self._closing:
                return False
            self._in_flight_requests += 1
            return True

    async def _decrement_in_flight(self):
        async with self._in_flight_lock:
            self._in_flight_requests -= 1
            if self._in_flight_requests <= 0 and self._in_flight_condition:
                self._in_flight_condition.notify_all()

    @property
    def in_flight_count(self) -> int:
        return self._in_flight_requests

    @property
    def is_closing(self) -> bool:
        return self._closing

    async def forward(
        self,
        request: web.Request,
        route_match: RouteMatch,
        context: GatewayContext,
    ) -> web.Response:
        if not await self._increment_in_flight():
            logger.warning(f"Router is closing, rejecting request: {request.path}")
            return web.Response(
                status=503,
                text="Service Unavailable - Router is shutting down",
                content_type="text/plain"
            )
        
        try:
            if self._client_session is None:
                self._client_session = ClientSession()
            
            route = route_match.route
            
            target_path = route.build_target_path(request.path, route_match.path_match)
            
            query_string = request.query_string
            if route.target.query:
                if query_string:
                    query_string = f"{route.target.query}&{query_string}"
                else:
                    query_string = route.target.query
            
            target_url = route.target.build_url(target_path, query_string)
            
            headers = self._prepare_headers(request)
            
            timeout_config = None
            if route.route_config.timeout:
                timeout_config = ClientTimeout(
                    total=route.route_config.timeout.total_timeout_seconds,
                    connect=route.route_config.timeout.connect_timeout_seconds,
                )
            elif context.metadata.get("connect_timeout") or context.metadata.get("read_timeout"):
                timeout_config = ClientTimeout(
                    connect=context.metadata.get("connect_timeout", 5.0),
                    sock_read=context.metadata.get("read_timeout", 10.0),
                )
            
            try:
                body = await request.read()
                
                logger.debug(f"Forwarding {request.method} {request.path} -> {target_url}")
                
                async with self._client_session.request(
                    method=request.method,
                    url=target_url,
                    headers=headers,
                    data=body if body else None,
                    timeout=timeout_config,
                    allow_redirects=False,
                ) as resp:
                    response_headers = self._prepare_response_headers(resp.headers)
                    
                    response_body = await resp.read()
                    
                    return web.Response(
                        status=resp.status,
                        headers=response_headers,
                        body=response_body,
                    )
                    
            except asyncio.TimeoutError:
                logger.error(f"Timeout forwarding to {target_url}")
                return web.Response(
                    status=504,
                    text="Gateway Timeout",
                    content_type="text/plain"
                )
            except ClientError as e:
                logger.error(f"Client error forwarding to {target_url}: {e}")
                return web.Response(
                    status=502,
                    text="Bad Gateway",
                    content_type="text/plain"
                )
            except Exception as e:
                logger.error(f"Error forwarding to {target_url}: {e}")
                return web.Response(
                    status=500,
                    text="Internal Server Error",
                    content_type="text/plain"
                )
        finally:
            await self._decrement_in_flight()

    def _prepare_headers(self, request: web.Request) -> Dict[str, str]:
        headers = {}
        hop_by_hop = {
            "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
            "te", "trailer", "transfer-encoding", "upgrade", "host"
        }
        
        for key, value in request.headers.items():
            if key.lower() not in hop_by_hop:
                headers[key] = value
        
        forwarded_for = request.remote or ""
        if request.headers.get("X-Forwarded-For"):
            forwarded_for = f"{request.headers['X-Forwarded-For']}, {forwarded_for}"
        if forwarded_for:
            headers["X-Forwarded-For"] = forwarded_for
        
        x_forwarded_proto = request.headers.get("X-Forwarded-Proto", "http")
        headers["X-Forwarded-Proto"] = x_forwarded_proto
        
        x_forwarded_host = request.headers.get("X-Forwarded-Host", request.host)
        headers["X-Forwarded-Host"] = x_forwarded_host
        
        return headers

    def _prepare_response_headers(self, resp_headers) -> Dict[str, str]:
        headers = {}
        hop_by_hop = {
            "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
            "te", "trailer", "transfer-encoding", "upgrade", "content-encoding"
        }
        
        for key, value in resp_headers.items():
            if key.lower() not in hop_by_hop:
                headers[key] = value
        
        return headers

    async def close(self, timeout: float = DEFAULT_CLOSE_TIMEOUT_SECONDS):
        async with self._in_flight_lock:
            if self._closing:
                return
            self._closing = True
            logger.info(f"Router starting graceful shutdown, in-flight requests: {self._in_flight_requests}")
        
        if self._in_flight_condition is None:
            self._in_flight_condition = asyncio.Condition(self._in_flight_lock)
        
        try:
            async with self._in_flight_condition:
                if self._in_flight_requests > 0:
                    logger.info(f"Waiting for {self._in_flight_requests} in-flight requests to complete...")
                    try:
                        await asyncio.wait_for(
                            self._in_flight_condition.wait_for(
                                lambda: self._in_flight_requests <= 0
                            ),
                            timeout=timeout
                        )
                        logger.info("All in-flight requests completed")
                    except asyncio.TimeoutError:
                        logger.warning(
                            f"Timeout waiting for in-flight requests ({self._in_flight_requests} remaining)"
                        )
        except Exception as e:
            logger.error(f"Error during graceful shutdown: {e}")
        finally:
            if self._client_session:
                await self._client_session.close()
                self._client_session = None
                logger.info("Closed router client session")

    @property
    def routes(self) -> List[Route]:
        return list(self._routes)

    @property
    def named_routes(self) -> Dict[str, Route]:
        return dict(self._named_routes)
