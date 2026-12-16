from typing import Dict, Optional
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, DeclarativeBase
from pydantic_settings import BaseSettings, SettingsConfigDict


# Placeholder values that must never reach production. Startup refuses to
# continue when secrets are missing or left at these known-bad values.
_KNOWN_BAD_SECRETS = {
    "your-secret-api-key-here-change-in-production",
    "change-this-to-a-long-random-secret",
    "change-me",
    "secret",
}


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    DATABASE_URL: str
    SECRET_KEY: str = ""   # JWT signing key — REQUIRED, see validate_security_settings()
    API_KEY: str = ""      # shared gateway/dashboard ingestion key — REQUIRED
    SMMS_BASE_URL: str = "https://smms.indianrailways.gov.in/api"
    SMMS_API_KEY: str = ""  # optional: only needed when SMMS integration is enabled
    VENDOR_CODE: str = "XYZ"
    VENDOR_NAME: str = "XYZ Signalling Ltd"
    ENVIRONMENT: str = "development"
    EXPOSE_API_DOCS: bool = True
    METRICS_REQUIRE_AUTH: bool = False
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 480
    CORS_ALLOW_ORIGINS: str = (
        "http://localhost:3000,http://localhost:3001,http://localhost:5173,"
        "http://127.0.0.1:3000,http://127.0.0.1:3001,http://127.0.0.1:5173"
    )

    # Redis config settings loaded from .env
    REDIS_URL: Optional[str] = None
    REDIS_HOST: str = "localhost"
    REDIS_PORT: int = 6379
    REDIS_DB: int = 0
    REDIS_PASSWORD: Optional[str] = None

    # ── mTLS (Annexure B §6) ──────────────────────────────────────────────
    # TLS itself is terminated by the reverse proxy (nginx/Traefik/etc), not
    # by this app — by the time a request reaches FastAPI, the TLS handshake
    # is already done. What this app CAN do is verify the proxy actually
    # performed client-certificate verification before forwarding the
    # request, via the standard headers nginx sets after a successful mTLS
    # handshake. See deployment/nginx-mtls.conf.example for the proxy config
    # that populates these headers.
    #
    # Defaults to False so this doesn't break existing dev/staging
    # deployments that don't have mTLS terminated yet — set True in
    # production once the reverse proxy is configured for client-cert auth.
    REQUIRE_MTLS: bool = False
    MTLS_VERIFY_HEADER: str = "X-SSL-Client-Verify"   # nginx sets this to "SUCCESS" on a valid client cert
    MTLS_CN_HEADER: str = "X-SSL-Client-CN"            # nginx sets this to the certificate's Common Name

    # MQTT ingestion (see deployment/mqtt.md)
    MQTT_ENABLED: bool = False
    MQTT_HOST: str = ""
    MQTT_PORT: int = 1883
    MQTT_USERNAME: Optional[str] = None
    MQTT_PASSWORD: Optional[str] = None
    MQTT_TLS: bool = False
    MQTT_TLS_CA_CERT: Optional[str] = None       # path; None = system CA store
    MQTT_TLS_CLIENT_CERT: Optional[str] = None   # path, for broker-side mTLS
    MQTT_TLS_CLIENT_KEY: Optional[str] = None
    MQTT_CLIENT_ID: str = "rdpms-backend"        # fixed id => persistent session
    # must contain {stngw_id} and {kind} exactly once each
    MQTT_TOPIC_TEMPLATE: str = "rdpms/{stngw_id}/{kind}"
    # optional JSON renaming a kind in the topic, e.g. {"fixed": "parameters/fixed"}
    MQTT_KIND_NAMES: Dict[str, str] = {}
    # optional static MQTT topics without placeholders mapped to a kind, e.g. {"JARS/RDPMS/JARS": "fixed"}
    MQTT_STATIC_TOPICS: Dict[str, str] = {"JARS/RDPMS/JARS": "fixed"}
    MQTT_QOS: int = 1
    # shared-subscription group; only needed with more than one backend instance
    MQTT_SHARED_GROUP: str = ""
    MQTT_MAX_PAYLOAD_BYTES: int = 2_000_000
    # When True, MQTT subscriber runs only in the dedicated queue worker process
    # rather than inside each HTTP web worker (prevents ClientId fights on AWS IoT Core).
    MQTT_RUN_IN_WORKER: bool = False
    # Control whether TaskScheduler background loops run in the web process.
    SCHEDULER_ENABLED: bool = True

    # ── Redis Streams Queue & Batch Worker (500k+ msg/day) ───────────────────
    QUEUE_ENABLED: bool = False
    QUEUE_HTTP_WEBHOOKS: bool = True
    QUEUE_SHARDS: int = 8
    QUEUE_BATCH_SIZE: int = 500
    QUEUE_FLUSH_MS: int = 200
    QUEUE_MAX_RETRIES: int = 3
    QUEUE_STREAM_MAXLEN: int = 100000
    # ── Encrypted Backend License Gate ───────────────────────────────────────
    LICENSE_ENFORCEMENT_ENABLED: bool = False
    LICENSE_ENCRYPTION_KEY: str = ""
    LICENSE_MASTER_KEY: str = ""
    LICENSE_ALLOW_GENERATE_ENDPOINT: bool = True
    LICENSE_LOCK_WEBHOOKS: bool = False

    @property
    def cors_origins_list(self) -> list[str]:
        return [o.strip() for o in (self.CORS_ALLOW_ORIGINS or "").split(",") if o.strip()]

    @property
    def docs_enabled(self) -> bool:
        return bool(self.EXPOSE_API_DOCS) and self.ENVIRONMENT.strip().lower() != "production"

    @property
    def database_url(self) -> str:
        # Fix postgres:// -> postgresql:// for SQLAlchemy
        url = self.DATABASE_URL
        if url.startswith("postgres://"):
            url = url.replace("postgres://", "postgresql://", 1)
        if "render.com" in url and "sslmode=" not in url:
            sep = "&" if "?" in url else "?"
            url = f"{url}{sep}sslmode=require"
        return url


settings = Settings()


def validate_security_settings() -> None:
    """Fail fast at startup when secrets are missing or left at known-bad
    placeholder values. Raises RuntimeError listing every offender so the
    operator sees all problems in one boot, not one per restart.
    """
    errors: list[str] = []
    warnings: list[str] = []

    secret = (settings.SECRET_KEY or "").strip()
    if not secret:
        errors.append("SECRET_KEY is not set (required for JWT signing)")
    elif secret.lower() in _KNOWN_BAD_SECRETS:
        errors.append("SECRET_KEY is still the documented placeholder value")
    elif len(secret) < 32:
        errors.append("SECRET_KEY is too short — use >= 32 random characters")

    api_key = (settings.API_KEY or "").strip()
    if not api_key:
        errors.append("API_KEY is not set (required for gateway ingestion auth)")
    elif api_key.lower() in _KNOWN_BAD_SECRETS:
        errors.append("API_KEY is still the documented placeholder value")

    smms_key = (settings.SMMS_API_KEY or "").strip()
    if not smms_key or smms_key.lower() in _KNOWN_BAD_SECRETS:
        warnings.append(
            "SMMS_API_KEY is unset/placeholder — SMMS integration endpoints will reject requests"
        )

    if settings.MQTT_ENABLED:
        if not (settings.MQTT_HOST or "").strip():
            errors.append("MQTT_ENABLED is true but MQTT_HOST is not set")
        if settings.MQTT_QOS not in (0, 1, 2):
            errors.append("MQTT_QOS must be 0, 1 or 2")
        from app.services.mqtt_service import validate_topic_config  # lazy: avoids import cycle
        errors.extend(validate_topic_config(settings.MQTT_TOPIC_TEMPLATE, settings.MQTT_KIND_NAMES, settings.MQTT_STATIC_TOPICS))
        if not settings.MQTT_USERNAME and not settings.MQTT_TLS_CLIENT_CERT:
            warnings.append(
                "MQTT is enabled without credentials or a client certificate — "
                "make sure the broker restricts who may publish to the ingestion topics"
            )

    if settings.QUEUE_ENABLED:
        import os
        if not (settings.REDIS_URL or "").strip() and not os.getenv("REDIS_HOST"):
            errors.append("QUEUE_ENABLED is true but neither REDIS_URL nor REDIS_HOST is configured")
        if settings.QUEUE_SHARDS < 1:
            errors.append("QUEUE_SHARDS must be >= 1")
        if settings.QUEUE_BATCH_SIZE < 1:
            errors.append("QUEUE_BATCH_SIZE must be >= 1")
        if settings.QUEUE_MAX_RETRIES < 0:
            errors.append("QUEUE_MAX_RETRIES must be >= 0")
            
    if settings.LICENSE_ENFORCEMENT_ENABLED:
        enc_key = (settings.LICENSE_ENCRYPTION_KEY or "").strip()
        master_key = (settings.LICENSE_MASTER_KEY or "").strip()
        if not enc_key or enc_key.lower() in _KNOWN_BAD_SECRETS or len(enc_key) < 32:
            errors.append("LICENSE_ENFORCEMENT_ENABLED is true but LICENSE_ENCRYPTION_KEY is missing or < 32 chars")
        if settings.LICENSE_ALLOW_GENERATE_ENDPOINT and (
            not master_key or master_key.lower() in _KNOWN_BAD_SECRETS or len(master_key) < 32
        ):
            errors.append("LICENSE_ALLOW_GENERATE_ENDPOINT is true but LICENSE_MASTER_KEY is missing or < 32 chars")
    for w in warnings:
        print(f"WARNING: {w}")

    if errors:
        raise RuntimeError(
            "Refusing to start due to insecure configuration:\n  - " + "\n  - ".join(errors)
        )



engine_kwargs = {"pool_pre_ping": True}
if not settings.database_url.startswith("sqlite"):
    engine_kwargs.update({
        "pool_recycle": 300,
        "pool_size": 10,
        "max_overflow": 20,
    })
engine = create_engine(settings.database_url, **engine_kwargs)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


class Base(DeclarativeBase):
    pass


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()