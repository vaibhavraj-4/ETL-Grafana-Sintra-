"""
Auth middleware.

Two layers of protection:
  1. Shared secret (X-Admin-Secret header) — proves the caller is the
     authorised Grafana, not another machine on the same network segment.
     Required ONLY if ADMIN_SHARED_SECRET is set in the environment; if it's
     empty (e.g. pure-loopback dev), the check is skipped.
  2. Source-IP allow-list — the request must come from an approved address.
  3. X-WEBAUTH-USER header — set by Grafana's auth_proxy, identifies the user.

When the API is reachable beyond localhost (e.g. from the Silva Grafana over
the datacenter network), the shared secret is what stops a forged
X-WEBAUTH-USER from another host on the segment. The source-IP check narrows
it to Silva; the secret proves it's really Silva's Grafana.
"""

import hmac
from fastapi import Request, HTTPException
from . import settings


def _check_shared_secret(request: Request) -> None:
    """
    If a shared secret is configured, require it on every request.
    Uses constant-time comparison to avoid timing attacks.
    Skipped entirely when ADMIN_SHARED_SECRET is empty (loopback-only dev).
    """
    expected = settings.ADMIN_SHARED_SECRET
    if not expected:
        return  # no secret configured → loopback-only mode, skip the check

    provided = request.headers.get(settings.ADMIN_SECRET_HEADER, "")
    # constant-time compare so a wrong secret can't be guessed by timing
    if not hmac.compare_digest(provided, expected):
        raise HTTPException(
            status_code=401,
            detail="Invalid or missing admin secret",
        )


def get_authenticated_user(request: Request) -> str:
    """
    Extract and validate the authenticated user from request headers.
    Returns the username on success, raises 401 only on secret/IP failure.

    Username handling (no auth-proxy):
      We do NOT require Grafana's reserved X-WEBAUTH-USER header, because
      Grafana blocks datasources from setting it as a static custom header
      (a security measure against spoofing the auth-proxy user). Instead we
      read an optional, non-reserved header (X-Admin-User) that the Grafana
      datasource CAN set. If absent, we default to a generic actor name.

      Security does NOT depend on this header — access is gated by the shared
      secret + source-IP allow-list below. The username is only a label for
      the audit log, so a sensible default is fine.

      For backward compatibility we still honour X-WEBAUTH-USER if present
      (e.g. local curl tests, or if auth-proxy is ever enabled later).
    """
    # 1. Shared secret (if configured) — the real access gate once the API
    #    is reachable from off-box.
    _check_shared_secret(request)

    # 2. Source IP must be in the allow-list (loopback, plus Silva's IP).
    client_ip = request.client.host if request.client else None
    if client_ip not in settings.ALLOWED_SOURCE_IPS:
        raise HTTPException(
            status_code=401,
            detail=f"Source IP {client_ip} not in allow-list",
        )

    # 3. Username — optional, label-only. Try the non-reserved header first
    #    (what the Grafana datasource sets), then the legacy auth-proxy header,
    #    then fall back to a generic default.
    username = (
        request.headers.get(settings.ADMIN_USER_HEADER)
        or request.headers.get(settings.AUTH_HEADER)
        or settings.DEFAULT_ACTOR
    )
    username = username.strip() or settings.DEFAULT_ACTOR
    return username
