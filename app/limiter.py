import os
from slowapi import Limiter
from slowapi.util import get_remote_address
from app.database import settings


def _resolve_limiter_storage() -> str:
    if (settings.REDIS_URL or "").strip():
        return settings.REDIS_URL.strip()
    redis_host = os.getenv("REDIS_HOST", "").strip()
    if redis_host:
        redis_port = os.getenv("REDIS_PORT", str(settings.REDIS_PORT))
        redis_db = os.getenv("REDIS_DB", str(settings.REDIS_DB))
        redis_password = os.getenv("REDIS_PASSWORD") or settings.REDIS_PASSWORD
        auth = f":{redis_password}@" if redis_password else ""
        return f"redis://{auth}{redis_host}:{redis_port}/{redis_db}"
    return "memory://"


limiter = Limiter(
    key_func=get_remote_address,
    storage_uri=_resolve_limiter_storage(),
    in_memory_fallback_enabled=True,
    swallow_errors=True,
)
