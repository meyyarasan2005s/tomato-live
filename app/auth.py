import hashlib
import hmac
import secrets
import time

import jwt

from . import config
from .errors import ApiError

_SECRET = config.JWT_SECRET


def init_secret(value: str):
    global _SECRET
    _SECRET = value


def issue(user_id: str, role: str, ttl: int = 86400) -> str:
    now = int(time.time())
    return jwt.encode({"sub": user_id, "role": role, "iat": now, "exp": now + ttl}, _SECRET, "HS256")


def authenticate(request, *roles: str) -> dict:
    header = request.headers.get("authorization", "")
    token = header[7:] if header.lower().startswith("bearer ") else ""
    # EventSource cannot set headers, so only the tracking stream accepts ?token=
    if not token and request.url.path.endswith("/track"):
        token = request.query_params.get("token", "")
    if not token:
        raise ApiError(401, "UNAUTHENTICATED", "Bearer token required")
    try:
        claims = jwt.decode(token, _SECRET, algorithms=["HS256"], options={"require": ["exp", "sub"]})
    except jwt.PyJWTError:
        raise ApiError(401, "INVALID_TOKEN", "Token is invalid or expired")
    if roles and claims.get("role") not in roles:
        raise ApiError(403, "FORBIDDEN", f"Requires role: {', '.join(roles)}")
    return {"id": claims["sub"], "role": claims["role"]}


def hash_password(password: str, salt: str | None = None) -> str:
    salt = salt or secrets.token_hex(16)
    digest = hashlib.scrypt(password.encode(), salt=bytes.fromhex(salt), n=2**14, r=8, p=1)
    return f"{salt}${digest.hex()}"


def verify_password(password: str, stored: str) -> bool:
    return hmac.compare_digest(hash_password(password, stored.split("$")[0]), stored)


def verify_webhook(header: str, raw: bytes, now: float | None = None):
    """X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>"""
    now = time.time() if now is None else now
    try:
        parts = dict(p.strip().split("=", 1) for p in header.split(","))
        ts, given = parts["t"], parts["v1"]
        age = abs(now - int(ts))
    except (ValueError, KeyError):
        raise ApiError(401, "INVALID_SIGNATURE", "Malformed or missing X-Signature")
    expected = hmac.new(config.WEBHOOK_SECRET.encode(), ts.encode() + b"." + raw, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected.encode(), given.encode()):
        raise ApiError(401, "INVALID_SIGNATURE", "Signature mismatch")
    if age > config.WEBHOOK_TOLERANCE_S:
        raise ApiError(401, "STALE_SIGNATURE", "Signature timestamp outside tolerance")
