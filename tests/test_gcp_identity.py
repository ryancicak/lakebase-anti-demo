"""server/gcp_identity.py: the App's token from its Unity Catalog service credential, the
operator's from `gcloud`, and no Google key anywhere."""

from __future__ import annotations

import subprocess
from typing import Any

import pytest

from server.gcp_api import GcpError
from server.gcp_identity import (
    CLOUD_PLATFORM_SCOPE,
    gcloud_token_source,
    service_credential_token_source,
)


class Credentials:
    def __init__(self, token: str | None = "t0ken", expiration_ms: int | None = 1_800_003_600_000):
        self.token = token
        self.expiration_ms = expiration_ms
        self.asked: list[tuple[str, list[str]]] = []

    def generate_temporary_service_credential(self, name: str, *, gcp_options: Any) -> Any:
        self.asked.append((name, gcp_options.scopes))
        oauth = type("Token", (), {"oauth_token": self.token})() if self.token is not None else None
        return type("Minted", (), {"gcp_oauth_token": oauth,
                                   "expiration_time": self.expiration_ms})()


def workspace(credentials: Credentials) -> Any:
    return type("Workspace", (), {"credentials": credentials})()


def test_the_app_takes_its_token_from_its_service_credential_with_the_cloud_platform_scope():
    credentials = Credentials()
    mint = service_credential_token_source(workspace(credentials), "anti_demo_test_app")
    token = mint()
    assert token.token == "t0ken"
    # `expiration_time` is epoch milliseconds (Phase 0, 2026-11-09); the client reads seconds.
    assert token.expires_at == 1_800_003_600.0
    assert credentials.asked == [("anti_demo_test_app", [CLOUD_PLATFORM_SCOPE])]


def test_a_credential_that_returns_no_token_is_a_named_refusal() -> None:
    mint = service_credential_token_source(workspace(Credentials(token=None)), "anti_demo_test_app")
    with pytest.raises(GcpError, match="returned no Google token"):
        mint()
    mint = service_credential_token_source(workspace(Credentials(token="")), "anti_demo_test_app")
    with pytest.raises(GcpError, match="returned no Google token"):
        mint()


def test_a_token_without_an_expiry_keeps_the_clients_ceiling() -> None:
    mint = service_credential_token_source(
        workspace(Credentials(expiration_ms=None)), "anti_demo_test_app")
    assert mint().expires_at is None


def test_an_empty_credential_name_or_scope_list_is_refused_before_any_call() -> None:
    with pytest.raises(ValueError, match="service credential name is empty"):
        service_credential_token_source(workspace(Credentials()), "  ")
    with pytest.raises(ValueError, match="at least one scope"):
        service_credential_token_source(workspace(Credentials()), "anti_demo_test_app", scopes=())


def test_the_operator_takes_a_token_from_gcloud_and_is_told_to_log_in_when_it_cannot() -> None:
    commands: list[list[str]] = []

    def run(command: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        commands.append(command)
        if command[1] == "config":
            return subprocess.CompletedProcess(command, 0, stdout="operator@example.com\n",
                                               stderr="")
        return subprocess.CompletedProcess(command, 0, stdout="ya29.token\n", stderr="")

    token = gcloud_token_source(run=run)()
    assert (token.token, token.expires_at) == ("ya29.token", None)
    assert commands == [["gcloud", "auth", "print-access-token"]]
    gcloud_token_source(account="operator@example.com", run=run)()
    assert commands[-1] == ["gcloud", "auth", "print-access-token", "--account",
                            "operator@example.com"]
    with pytest.raises(GcpError, match="original Google operator"):
        gcloud_token_source(account="another@example.com", run=run)()
    assert commands[-1] == ["gcloud", "config", "get-value", "account"]

    def refuse(command: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(command, 1, stdout="", stderr="not logged in")

    with pytest.raises(GcpError, match="run 'gcloud auth login'") as failure:
        gcloud_token_source(run=refuse)()
    assert failure.value.code == "GCLOUD_AUTH_LOGIN_REQUIRED"
