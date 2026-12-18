"""Where the GCP edition's Google access tokens come from. No Google key is held anywhere.

* **The deployed App** asks Unity Catalog for one. The installation has a service credential
  whose Databricks-generated service account holds the App's project roles, and the App's service
  principal holds ACCESS on it. So `generate_temporary_service_credential` mints an OAuth access
  token for that account, with the ``cloud-platform`` scope.
  - Phase 0 (2026-11-09, the gate workspace) measured it: `gcp_oauth_token.oauth_token` comes
    with `expiration_time` in epoch milliseconds, about an hour out; an IAM grant on the account
    took about a minute to be honored.
  - A metastore admin can mint the same token, as they can read anything the metastore governs.
* **The operator's laptop** uses `gcloud auth print-access-token`, the signed-in identity
  Terraform's Application Default Credentials run as.

Both are `GcpClient` token sources: a callable returning an `AccessToken`, called again as the
client's reuse window ends. Neither puts a token in a message.
"""

from __future__ import annotations

import subprocess
from collections.abc import Callable, Sequence
from typing import Any

from .gcp_api import AccessToken, GcpError

#: The one scope every Google API the edition drives accepts.
CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform"


def service_credential_token_source(
    workspace: Any, credential_name: str, *, scopes: Sequence[str] = (CLOUD_PLATFORM_SCOPE,)
) -> Callable[[], AccessToken]:
    """The App's token: Unity Catalog mints it as the service credential's service account."""

    from databricks.sdk.service.catalog import GenerateTemporaryServiceCredentialGcpOptions

    if not credential_name.strip():
        raise ValueError("the App's service credential name is empty")
    if not scopes:
        raise ValueError("a service credential token needs at least one scope")

    def mint() -> AccessToken:
        minted = workspace.credentials.generate_temporary_service_credential(
            credential_name,
            gcp_options=GenerateTemporaryServiceCredentialGcpOptions(scopes=list(scopes)),
        )
        oauth = getattr(minted, "gcp_oauth_token", None)
        token = getattr(oauth, "oauth_token", None) if oauth is not None else None
        if not token:
            raise GcpError(f"service credential {credential_name} returned no Google token")
        expiration_ms = getattr(minted, "expiration_time", None)
        expires_at = float(expiration_ms) / 1000.0 if expiration_ms else None
        return AccessToken(str(token), expires_at)

    return mint


def gcloud_token_source(
    *, account: str | None = None,
    run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> Callable[[], AccessToken]:
    """The operator's token, from `gcloud auth login`.

    `gcloud` doesn't say when the token it hands back expires, and it may be one it cached with
    minutes left, so the token carries no expiry: the client reuses it for its ceiling and mints
    again on a 401 (`GcpClient.request`).
    """

    command = ["gcloud", "auth", "print-access-token"]
    if account:
        command.extend(["--account", account])

    def mint() -> AccessToken:
        # A pinned installation is not permission to select a different signed-in
        # account. Check on each mint, then pin the command even if the default
        # changes between these calls.
        if account:
            selected = run(["gcloud", "config", "get-value", "account"],
                           capture_output=True, text=True, timeout=60, check=False)
            if selected.returncode or (selected.stdout or "").strip() != account:
                raise GcpError("Select the original Google operator before continuing",
                               code="GCLOUD_OPERATOR_CHANGED")
        result = run(command, capture_output=True, text=True, timeout=60, check=False)
        token = (result.stdout or "").strip()
        if result.returncode != 0 or not token:
            # The release checks print the code, never the potentially sensitive CLI output.
            raise GcpError("gcloud could not mint an access token: run 'gcloud auth login', "
                           "then try again", code="GCLOUD_AUTH_LOGIN_REQUIRED")
        return AccessToken(token)

    return mint
