import asyncio
import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    List,
    Optional,
    Tuple,
    TypeVar,
)
from aiohttp import web

from apigateway.config.schema import RouteConfig

logger = logging.getLogger(__name__)

Request = web.Request
Response = web.Response
NextHandler = Callable[[Request], Awaitable[Response]]


class MiddlewareType(Enum):
    PRE_PROCESS = "pre_process"
    POST_PROCESS = "post_process"
    AROUND = "around"
    ERROR_HANDLER = "error_handler"


@dataclass
class GatewayContext:
    route_config: Optional[RouteConfig] = None
    request_id: str = ""
    start_time: float = 0.0
    metadata: Dict[str, Any] = None

    def __post_init__(self):
        if self.metadata is None:
            self.metadata = {}


class BaseMiddleware(ABC):
    def __init__(self, name: str, middleware_type: MiddlewareType = MiddlewareType.AROUND):
        self._name = name
        self._type = middleware_type
        self._enabled = True

    @property
    def name(self) -> str:
        return self._name

    @property
    def type(self) -> MiddlewareType:
        return self._type

    @property
    def enabled(self) -> bool:
        return self._enabled

    @enabled.setter
    def enabled(self, value: bool):
        self._enabled = value

    async def before_request(self, request: Request, context: GatewayContext) -> Tuple[bool, Optional[Response]]:
        return True, None

    async def after_request(self, request: Request, response: Response, context: GatewayContext) -> Response:
        return response

    async def on_error(self, request: Request, error: Exception, context: GatewayContext) -> Optional[Response]:
        return None

    @abstractmethod
    async def __call__(
        self,
        request: Request,
        handler: NextHandler,
        context: GatewayContext,
    ) -> Response:
        pass


class SimpleMiddleware(BaseMiddleware):
    def __init__(
        self,
        name: str,
        before_handler: Optional[Callable[[Request, GatewayContext], Awaitable[Tuple[bool, Optional[Response]]]]] = None,
        after_handler: Optional[Callable[[Request, Response, GatewayContext], Awaitable[Response]]] = None,
        error_handler: Optional[Callable[[Request, Exception, GatewayContext], Awaitable[Optional[Response]]]] = None,
        middleware_type: MiddlewareType = MiddlewareType.AROUND,
    ):
        super().__init__(name, middleware_type)
        self._before_handler = before_handler
        self._after_handler = after_handler
        self._error_handler = error_handler

    async def before_request(self, request: Request, context: GatewayContext) -> Tuple[bool, Optional[Response]]:
        if self._before_handler:
            return await self._before_handler(request, context)
        return True, None

    async def after_request(self, request: Request, response: Response, context: GatewayContext) -> Response:
        if self._after_handler:
            return await self._after_handler(request, response, context)
        return response

    async def on_error(self, request: Request, error: Exception, context: GatewayContext) -> Optional[Response]:
        if self._error_handler:
            return await self._error_handler(request, error, context)
        return None

    async def __call__(
        self,
        request: Request,
        handler: NextHandler,
        context: GatewayContext,
    ) -> Response:
        if not self.enabled:
            return await handler(request)

        should_continue, early_response = await self.before_request(request, context)
        if not should_continue and early_response is not None:
            return early_response

        try:
            response = await handler(request)
            response = await self.after_request(request, response, context)
            return response
        except Exception as e:
            error_response = await self.on_error(request, e, context)
            if error_response is not None:
                return error_response
            raise
