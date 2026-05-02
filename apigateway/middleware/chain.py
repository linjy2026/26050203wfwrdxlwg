import asyncio
import logging
import time
import uuid
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    List,
    Optional,
    Tuple,
)
from aiohttp import web

from apigateway.middleware.base import (
    BaseMiddleware,
    GatewayContext,
    MiddlewareType,
    NextHandler,
    Request,
    Response,
)

logger = logging.getLogger(__name__)


class MiddlewareChain:
    def __init__(self):
        self._middlewares: List[BaseMiddleware] = []
        self._pre_process: List[BaseMiddleware] = []
        self._post_process: List[BaseMiddleware] = []
        self._around: List[BaseMiddleware] = []
        self._error_handlers: List[BaseMiddleware] = []

    def add(self, middleware: BaseMiddleware, index: Optional[int] = None):
        if index is not None:
            self._middlewares.insert(index, middleware)
        else:
            self._middlewares.append(middleware)
        
        if middleware.type == MiddlewareType.PRE_PROCESS:
            self._pre_process.append(middleware)
        elif middleware.type == MiddlewareType.POST_PROCESS:
            self._post_process.append(middleware)
        elif middleware.type == MiddlewareType.AROUND:
            self._around.append(middleware)
        elif middleware.type == MiddlewareType.ERROR_HANDLER:
            self._error_handlers.append(middleware)
        
        logger.debug(f"Added middleware: {middleware.name} (type: {middleware.type})")

    def remove(self, middleware: BaseMiddleware):
        if middleware in self._middlewares:
            self._middlewares.remove(middleware)
        
        if middleware in self._pre_process:
            self._pre_process.remove(middleware)
        if middleware in self._post_process:
            self._post_process.remove(middleware)
        if middleware in self._around:
            self._around.remove(middleware)
        if middleware in self._error_handlers:
            self._error_handlers.remove(middleware)
        
        logger.debug(f"Removed middleware: {middleware.name}")

    def clear(self):
        self._middlewares.clear()
        self._pre_process.clear()
        self._post_process.clear()
        self._around.clear()
        self._error_handlers.clear()
        logger.debug("Cleared all middlewares")

    def get_middlewares(self) -> List[BaseMiddleware]:
        return list(self._middlewares)

    def create_handler(
        self,
        final_handler: Callable[[Request], Awaitable[Response]],
        route_config: Optional[Any] = None,
    ) -> Callable[[Request], Awaitable[Response]]:
        async def wrapped_handler(request: Request) -> Response:
            context = GatewayContext(
                route_config=route_config,
                request_id=str(uuid.uuid4()),
                start_time=time.time(),
                metadata={},
            )
            
            request["gateway_context"] = context
            
            handler_chain = self._build_around_chain(final_handler, context)
            
            try:
                for middleware in self._pre_process:
                    if not middleware.enabled:
                        continue
                    should_continue, early_response = await middleware.before_request(request, context)
                    if not should_continue and early_response is not None:
                        response = await self._run_post_process(request, early_response, context)
                        return response
                
                response = await handler_chain(request)
                
                response = await self._run_post_process(request, response, context)
                
                return response
                
            except Exception as e:
                error_response = await self._run_error_handlers(request, e, context)
                if error_response is not None:
                    return error_response
                raise
        
        return wrapped_handler

    def _build_around_chain(
        self,
        final_handler: NextHandler,
        context: GatewayContext,
    ) -> NextHandler:
        current_handler = final_handler
        
        for middleware in reversed(self._around):
            if not middleware.enabled:
                continue
                
            def create_wrapped(mw: BaseMiddleware, next_handler: NextHandler) -> NextHandler:
                async def wrapped(request: Request) -> Response:
                    return await mw(request, next_handler, context)
                return wrapped
            
            current_handler = create_wrapped(middleware, current_handler)
        
        return current_handler

    async def _run_post_process(
        self,
        request: Request,
        response: Response,
        context: GatewayContext,
    ) -> Response:
        current_response = response
        
        for middleware in reversed(self._post_process):
            if not middleware.enabled:
                continue
            try:
                current_response = await middleware.after_request(request, current_response, context)
            except Exception as e:
                logger.error(f"Error in post-process middleware {middleware.name}: {e}")
        
        return current_response

    async def _run_error_handlers(
        self,
        request: Request,
        error: Exception,
        context: GatewayContext,
    ) -> Optional[Response]:
        for middleware in self._error_handlers:
            if not middleware.enabled:
                continue
            try:
                response = await middleware.on_error(request, error, context)
                if response is not None:
                    return response
            except Exception as e:
                logger.error(f"Error in error-handler middleware {middleware.name}: {e}")
        
        return None

    @property
    def middleware_count(self) -> int:
        return len(self._middlewares)
