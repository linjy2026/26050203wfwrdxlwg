import asyncio
import logging
from typing import Optional
from aiohttp import web

from apigateway.middleware.base import (
    BaseMiddleware,
    GatewayContext,
    MiddlewareType,
    NextHandler,
    Request,
    Response,
)
from apigateway.config.schema import TimeoutConfig

logger = logging.getLogger(__name__)


class TimeoutMiddleware(BaseMiddleware):
    def __init__(self, config: Optional[TimeoutConfig] = None):
        super().__init__(name="timeout", middleware_type=MiddlewareType.AROUND)
        self._config = config or TimeoutConfig()
        self.enabled = self._config.enabled

    def update_config(self, config: TimeoutConfig):
        self._config = config
        self.enabled = config.enabled

    async def __call__(
        self,
        request: Request,
        handler: NextHandler,
        context: GatewayContext,
    ) -> Response:
        if not self.enabled:
            return await handler(request)

        timeout = self._config.total_timeout_seconds
        
        try:
            response = await asyncio.wait_for(
                handler(request),
                timeout=timeout
            )
            return response
            
        except asyncio.TimeoutError:
            logger.warning(f"Request timeout after {timeout}s: {request.path}")
            return web.Response(
                status=504,
                text="Gateway Timeout",
                content_type="text/plain"
            )


class ConnectTimeoutMiddleware(BaseMiddleware):
    def __init__(self, config: Optional[TimeoutConfig] = None):
        super().__init__(name="connect_timeout", middleware_type=MiddlewareType.PRE_PROCESS)
        self._config = config or TimeoutConfig()
        self.enabled = self._config.enabled

    def update_config(self, config: TimeoutConfig):
        self._config = config
        self.enabled = config.enabled

    async def before_request(self, request: Request, context: GatewayContext) -> tuple:
        if not self.enabled:
            return True, None
        
        context.metadata["connect_timeout"] = self._config.connect_timeout_seconds
        context.metadata["read_timeout"] = self._config.read_timeout_seconds
        
        return True, None
