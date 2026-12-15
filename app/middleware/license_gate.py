import asyncio
from starlette.responses import JSONResponse

from app.database import settings
from app.services.license_service import get_active_license_state

_EXEMPT_EXACT = {"/", "/api/unlock", "/api/generate-key", "/api/license/status"}
_EXEMPT_PREFIXES = ("/docs", "/redoc", "/openapi.json")


class LicenseGateMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        scope_type = scope.get("type")
        if scope_type not in ("http", "websocket") or not settings.LICENSE_ENFORCEMENT_ENABLED:
            await self.app(scope, receive, send)
            return

        path = scope.get("path", "")
        method = scope.get("method", "GET")

        if (
            method == "OPTIONS"
            or path in _EXEMPT_EXACT
            or path.startswith(_EXEMPT_PREFIXES)
            or (not settings.LICENSE_LOCK_WEBHOOKS and path.startswith("/webhook"))
        ):
            await self.app(scope, receive, send)
            return

        state = await asyncio.to_thread(get_active_license_state)
        if state.get("unlocked"):
            await self.app(scope, receive, send)
            return

        if scope_type == "websocket":
            await send({"type": "websocket.close", "code": 4403, "reason": "Backend license locked or expired"})
            return

        resp = JSONResponse(
            status_code=423,
            content={
                "status": False,
                "code": "BACKEND_LOCKED",
                "message": "Backend access is locked or license expired. Unlock via POST /api/unlock.",
            },
        )
        await resp(scope, receive, send)