"""Coupa OAuth2 client-credentials auth and scope resolution for selected streams."""

from __future__ import annotations

from typing import TYPE_CHECKING, Dict, Optional, Set

import requests
from hotglue_singer_sdk.authenticators import OAuthAuthenticator, SingletonMeta
from hotglue_singer_sdk.helpers._util import utc_now
from hotglue_singer_sdk.tap_base import InvalidCredentialsError

if TYPE_CHECKING:
    from hotglue_singer_sdk.tap_base import Tap

BASE_OAUTH_SCOPE = "core.common.read"
# Stream name / API path prefix -> Coupa scope for token requests and 403 hints.
STREAM_OAUTH_SCOPES: Dict[str, str] = {
    "invoices": "core.invoice.read",
    "suppliers": "core.supplier.read",
}


def parse_scope_tokens(scope: Optional[str]) -> Set[str]:
    """Split a space-separated OAuth scope string into tokens."""
    if not scope or not str(scope).strip():
        return set()
    return {part for part in str(scope).split() if part}


def collect_required_oauth_scopes(tap: "Tap") -> Set[str]:
    """Union OAuth scopes for selected streams and scopes implied by parent streams."""
    scopes: Set[str] = {BASE_OAUTH_SCOPE}
    streams = getattr(tap, "streams", None) or {}
    for stream in streams.values():
        if not (stream.selected or stream.has_selected_descendents):
            continue
        if stream.name in STREAM_OAUTH_SCOPES:
            scopes.add(STREAM_OAUTH_SCOPES[stream.name])
        parent_type = getattr(stream, "parent_stream_type", None)
        if parent_type is not None and parent_type.name in STREAM_OAUTH_SCOPES:
            scopes.add(STREAM_OAUTH_SCOPES[parent_type.name])
    return scopes


def resolve_oauth_scope(tap: "Tap") -> str:
    """Merge config scope with scopes required for the current catalog selection."""
    config = tap.config
    configured = config.get("scope") or config.get("related_scopes")
    tokens = parse_scope_tokens(configured)
    tokens |= collect_required_oauth_scopes(tap)
    return " ".join(sorted(tokens))


def format_forbidden_api_error(
    status_code: int,
    reason: str,
    path: str,
    request_url: str,
    response_body: str,
    scope_used: str,
) -> str:
    """Build a 403 message that names the likely missing Coupa scope."""
    resource = (path or "").strip("/").split("/")[0]
    needed = STREAM_OAUTH_SCOPES.get(resource)
    hint = ""
    if needed:
        fix = (
            "Select the related stream in the catalog or add it to tap config scope."
            if needed not in parse_scope_tokens(scope_used)
            else "Verify it is enabled on your Coupa OIDC client."
        )
        hint = f" This endpoint requires {needed}. {fix} "
    snippet = (response_body or "[empty response body]")[:500]
    return (
        f"{status_code} {reason} for path: {path}."
        f"{hint} OAuth scope used for this run: {scope_used}."
        f" Full request url: {request_url}. Response: {snippet}"
    )


class CoupaOAuthAuthenticator(OAuthAuthenticator, metaclass=SingletonMeta):
    """Coupa client-credentials OAuth, one token per tap process."""

    @property
    def oauth_request_body(self) -> dict:
        """Form body for Coupa's client_credentials token request."""
        if not self.client_id or not self.client_secret:
            raise InvalidCredentialsError("client_id and client_secret are required")
        return {
            "grant_type": "client_credentials",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "scope": self.oauth_scopes,
        }

    def update_access_token(self) -> None:
        """Request a new access token locally (no Hotglue refresh API or config writes)."""
        request_time = utc_now()
        try:
            token_response = requests.post(
                self.auth_endpoint,
                data=self.oauth_request_payload,
                timeout=30,
            )
        except Exception as exc:
            raise InvalidCredentialsError(
                f"Exception during OAuth2 token request: {exc}"
            ) from exc
        if token_response.status_code != 200:
            scope = self.oauth_scopes or ""
            snippet = (token_response.text or "")[:500]
            raise InvalidCredentialsError(
                f"Failed to get Coupa OAuth2 token (HTTP {token_response.status_code}). "
                f"Requested scope: {scope}. "
                "Confirm those scopes are assigned in Coupa to your OIDC client under "
                "Setup > Integrations > OAuth2/OpenID Connect Clients. "
                f"Response: {snippet}"
            )
        token_json = token_response.json()
        self.access_token = token_json["access_token"]
        expires_in = token_json.get("expires_in", self._default_expiration or 3600)
        self.expires_in = int(expires_in) + int(request_time.timestamp())
        self.last_refreshed = request_time

    @classmethod
    def create_for_stream(cls, stream) -> "CoupaOAuthAuthenticator":
        """Create the tap singleton with catalog-derived OAuth scope."""
        tap = stream._tap
        scope = resolve_oauth_scope(tap)
        if not getattr(tap, "_coupa_oauth_scope_logged", False):
            tap.logger.info("Coupa OAuth scope for this run: %s", scope)
            tap._coupa_oauth_scope_logged = True
        instance = tap.config["instance_name"]
        return cls(
            stream=stream,
            auth_endpoint=f"https://{instance}.coupahost.com/oauth2/token",
            oauth_scopes=scope,
            default_expiration=3600,
        )