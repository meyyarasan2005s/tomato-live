"""All tunables, read once from the environment."""
import os


def _bool(name: str, default: bool = False) -> bool:
    return os.getenv(name, str(default)).strip().lower() in ("1", "true", "yes", "on")


def _num(name: str, default: float) -> float:
    return float(os.getenv(name, default))


REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
JWT_SECRET = os.getenv("JWT_SECRET", "")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
WEBHOOK_TOLERANCE_S = _num("WEBHOOK_TOLERANCE_S", 300)
ENABLE_EVAL = _bool("ENABLE_EVAL")
SEED_DEMO = _bool("SEED_DEMO", ENABLE_EVAL)  # public demo logins listed in the README
RUN_WORKER = _bool("RUN_WORKER", True)
ADMIN_EMAIL = os.getenv("ADMIN_EMAIL", "")
ADMIN_PASSWORD = os.getenv("ADMIN_PASSWORD", "")

OFFER_TIMEOUT_S = _num("OFFER_TIMEOUT_S", 30)
OFFLINE_AFTER_S = _num("OFFLINE_AFTER_S", 60)
DISPATCH_RADIUS_M = _num("DISPATCH_RADIUS_M", 5000)
DISPATCH_RETRY_S = _num("DISPATCH_RETRY_S", 2)
BATCH_DETOUR_M = _num("BATCH_DETOUR_M", 500)
SURGE_BATCH_DETOUR_M = _num("SURGE_BATCH_DETOUR_M", 1500)
REASSIGN_ON_OFFLINE = _bool("REASSIGN_ON_OFFLINE")
AUTO_ACCEPT_ON_PAYMENT = _bool("AUTO_ACCEPT_ON_PAYMENT")

RATE_LIMIT_ENABLED = _bool("RATE_LIMIT_ENABLED", True)

ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY", "")
ANTHROPIC_URL = os.getenv("ANTHROPIC_URL", "https://api.anthropic.com/v1/messages")
ANTHROPIC_MODEL = os.getenv("ANTHROPIC_MODEL", "claude-haiku-5-5")
