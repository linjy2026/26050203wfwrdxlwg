import asyncio
import logging
from typing import Optional, Set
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

_pending_requests: Set[asyncio.Task] = set()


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
        
        handler_task = asyncio.create_task(handler(request))
        _pending_requests.add(handler_task)
        
        try:
            response = await asyncio.wait_for(
                asyncio.shield(handler_task),
                timeout=timeout
            )
            return response
            
        except asyncio.TimeoutError:
            logger.warning(
                f"Request timeout after {timeout}s: {request.method} {request.path}, "
                f"cancelling upstream request..."
            )
            
            if not handler_task.done():
                handler_task.cancel()
                try:
                    await asyncio.wait_for(handler_task, timeout=2.0)
                except asyncio.CancelledError:
                    logger.debug(f"Upstream request for {request.path} was cancelled successfully")
                except asyncio.TimeoutError:
                    logger.warning(
                        f"Upstream request for {request.path} did not cancel cleanly within 2s"
                    )
                except Exception as e:
                    logger.warning(
                        f"Error while cancelling upstream request for {request.path}: {e}"
                    )
            
            return web.Response(
                status=504,
                text="Gateway Timeout",
                content_type="text/plain"
            )
        finally:
            _pending_requests.discard(handler_task)
            if not handler_task.done():
                handler_task.cancel()


async def cancel_all_pending_requests():
    """Cancel all pending requests (for graceful shutdown)"""
    if not _pending_requests:
        return
    
    logger.info(f"Cancelling {len(_pending_requests)} pending requests...")
    
    for task in _pending_requests:
        if not task.done():
            task.cancel()
    
    if _pending_requests:
        try:
            await asyncio.wait(_pending_requests, timeout=5.0)
        except Exception as e:
            logger.warning(f"Error while waiting for pending requests: {e}")
    
    _pending_requests.clear()
    logger.info("All pending requests cancelled")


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
