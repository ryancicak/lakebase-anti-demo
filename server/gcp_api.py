"""A small Google Cloud API client for the GCP edition, on the standard library alone.

The GCP edition drives about a dozen Google operations: AlloyDB restores, instances and the
managed pool's switch for Rounds 2, 3 and 5; Compute metadata, guest attributes and resets for the
Round 5 runners; Secret Manager and Pub/Sub for their credentials and control; Datastream's state
and Serverless Spark batches for Rounds 4 and 6; Cloud Asset, Service Usage and Service Networking
for the inventory and the preflight. It takes no Google client library for them, as the Azure
edition took no Azure SDK (`server/azure_arm.py`): every wheel the App installs is one more download
through a build proxy that has failed deploys before, and these calls are plain REST.

Tokens come from a `token_source`: the deployed App's is a Unity Catalog service credential, the
operator's laptop's is `gcloud auth print-access-token` (`server/gcp_identity.py`). So neither
holds a Google key.

**What Phase 0 measured that the API reference does not say** (2026-11-09, us-west1):

* **One operation per instance at a time.** A second write to an instance while one of its
  operations runs is refused with ``ABORTED: unable to queue the operation``. Nothing ran, so
  `patch_instance` sends it again within a bound (`OPERATION_QUEUE_RETRY_SECONDS`).
* **Operations are long.** A primary instance takes about 5.6 minutes to create, a restore to a
  point five seconds old 107 s and its instance 318 s, the pool's one update about 2 min 20 s
  with no restart. Every write here answers with an operation that `wait_operation` follows.
* **Two kinds of operation.** AlloyDB, Datastream, Dataproc and Service Networking answer with a
  ``google.longrunning.Operation`` (``name``, ``done``, ``error`` or ``response``); Compute
  answers with its own (``status`` RUNNING or DONE, ``selfLink``, ``error.errors``).

Synchronous, like boto3. The app calls it through ``asyncio.to_thread``.
"""

from __future__ import annotations

import base64
import http.client
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

ALLOYDB = "https://alloydb.googleapis.com/v1"
#: AlloyDB's beta API, read for one thing the v1 API does not return: a cluster's root CA, in the
#: cluster's ``certificateAuthorityInfo`` and its instances' ``connectionInfo`` (2026-12-09).
ALLOYDB_V1BETA = "https://alloydb.googleapis.com/v1beta"
COMPUTE = "https://compute.googleapis.com/compute/v1"
SECRET_MANAGER = "https://secretmanager.googleapis.com/v1"
PUBSUB = "https://pubsub.googleapis.com/v1"
CLOUD_ASSET = "https://cloudasset.googleapis.com/v1"
SERVICE_USAGE = "https://serviceusage.googleapis.com/v1"
SERVICE_NETWORKING = "https://servicenetworking.googleapis.com/v1"
DATASTREAM = "https://datastream.googleapis.com/v1"
DATAPROC = "https://dataproc.googleapis.com/v1"
IAM = "https://iam.googleapis.com/v1"
CLOUD_RESOURCE_MANAGER = "https://cloudresourcemanager.googleapis.com/v1"
STORAGE = "https://storage.googleapis.com/storage/v1"
#: Cloud Storage's media upload endpoint (the JSON API's, with the object's bytes as the body).
STORAGE_UPLOAD = "https://storage.googleapis.com/upload/storage/v1"

#: A Serverless Spark batch's states once it has ended; anything else is still going, or about to.
BATCH_ENDED_STATES = frozenset({"SUCCEEDED", "FAILED", "CANCELLED"})
#: How long a labels update on an AlloyDB resource is followed (the lease moves one). Phase 0 saw
#: metadata-only operations finish in seconds; the bound keeps a keeper pass from hanging on one.
LABEL_OPERATION_BOUND_SECONDS = 180.0
#: The API each service's resources are read and written through, by the host Cloud Asset puts in a
#: full resource name (``//<host>/<path>``). A bucket's path is its name alone, under ``/b/``.
_SERVICE_APIS: Mapping[str, str] = {
    "alloydb.googleapis.com": ALLOYDB,
    "compute.googleapis.com": COMPUTE,
    "secretmanager.googleapis.com": SECRET_MANAGER,
    "pubsub.googleapis.com": PUBSUB,
    "storage.googleapis.com": f"{STORAGE}/b",
    "iam.googleapis.com": IAM,
    "datastream.googleapis.com": DATASTREAM,
    "dataproc.googleapis.com": DATAPROC,
}


def resource_path(full_name: str) -> str:
    """A Cloud Asset full resource name's path: ``//alloydb.googleapis.com/projects/p/…`` is
    ``projects/p/…``, and ``//storage.googleapis.com/<bucket>`` is the bucket's name. A name that
    is already a path is returned as it is."""

    if not full_name.startswith("//"):
        return full_name
    parts = full_name.split("/", 3)
    return parts[3] if len(parts) == 4 else ""


def api_url(full_name: str) -> str:
    """The URL a resource is read at, from its Cloud Asset full resource name."""

    if not full_name.startswith("//"):
        raise ValueError(f"{full_name!r} is not a full resource name (//<service>/<path>)")
    host = full_name[2:].split("/", 1)[0]
    api = _SERVICE_APIS.get(host)
    if api is None:
        raise ValueError(f"no API is known for {host}")
    return f"{api}/{resource_path(full_name)}"

#: How long a token is reused at most. Google issues access tokens for about an hour.
TOKEN_REUSE_SECONDS = 1800.0
#: How long before its own expiry a token is minted again, so a call sent with it is still
#: accepted. A service credential's token says when it expires; `gcloud`'s does not.
TOKEN_EXPIRY_MARGIN_SECONDS = 120.0
#: Bounded retries for throttling and transient front-door failures (429, 5xx before a body).
REQUEST_ATTEMPTS = 5
#: How long the installer's and the uninstaller's clients wait out a throttle (HTTP 429) once a
#: call's own retries are spent (about 15 s): a pause of each of these in turn, or of Google's
#: Retry-After where it asks for longer (up to THROTTLE_PAUSE_CEILING_SECONDS), each followed by
#: the call's retries again. Four minutes of pauses, about five in all: a fresh install's preflight
#: stopped on a project read Google throttled through all five sends (2026-12-03), and the same
#: read answered three minutes later. A client takes none by default, and the deployed App's
#: clients never do: a wait like this inside a timed bout would change what the App measures.
THROTTLE_WAIT_SECONDS = (30.0, 60.0, 60.0, 90.0)
THROTTLE_PAUSE_CEILING_SECONDS = 120.0
#: Google's front end saying the service behind it didn't answer in time.
_GATEWAY_STATUSES = frozenset({502, 503, 504})
#: The server errors an idempotent call is sent again for, as boto3 retries 500-504.
_RETRIED_STATUSES = _GATEWAY_STATUSES | {500}
READ_TIMEOUT_SECONDS = 20.0
WRITE_TIMEOUT_SECONDS = 120.0
#: What a call that got no answer at all raises; urllib leaves sending again to the caller.
_UNANSWERED = (OSError, http.client.HTTPException)
#: How often an operation is polled. One second keeps a measured switch time honest to the second.
OPERATION_POLL_SECONDS = 1.0
#: AlloyDB runs one operation per instance at a time and refuses a second with ABORTED. Nothing
#: ran, so the write is sent again after this long, within the bound.
OPERATION_QUEUE_RETRY_SECONDS = 5.0
OPERATION_QUEUE_BOUND_SECONDS = 600.0
#: The pool's client ceiling Round 5 sets: Azure's off-by-one admitted 9,999 at 10,000, so 10,100.
POOL_MAX_CLIENT_CONNECTIONS = 10_100
#: The managed pool's ``pool_mode`` flag values; AlloyDB refuses any other, uppercase included
#: (FINDINGS 60: 'allowed values are ["session" "transaction"]').
POOL_MODES = frozenset({"session", "transaction"})


class GcpError(RuntimeError):
    """A Google API call failed after the client's own retry budget.

    Its message carries Google's status and message and the resource's own name, never the project
    ID or a bearer token: the operator log quotes this server's messages.
    """

    def __init__(self, message: str, *, status: int | None = None, code: str | None = None,
                 retry_after: float = 0.0, write_refused: bool = False) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.retry_after = retry_after
        self.write_refused = write_refused

    @property
    def retry_can_clear(self) -> bool:
        # The startup gate follows the lane errors' causes. An answered throttle
        # or service outage, unlike a 400/403, can clear on the next fenced reset.
        return (self.status in (408, 429) or self.status in _RETRIED_STATUSES
                or self.code == "GCP_TRANSPORT_NO_RESPONSE")


class OperationFailed(GcpError):
    """A long-running operation Google accepted finished with an error."""


@dataclass(frozen=True)
class AccessToken:
    """A bearer token and, when the minter says, the epoch second it expires at."""

    token: str
    expires_at: float | None = None

    def __post_init__(self) -> None:
        if not self.token.strip():
            raise ValueError("an access token is empty")


TokenSource = Callable[[], AccessToken]
#: Read and verify the current resource; None only on a direct 404. Raise on uncertainty.
VerifiedRead = Callable[[], Mapping[str, Any] | None]


@dataclass(frozen=True)
class Response:
    status: int
    body: Any
    headers: Mapping[str, str]


#: (method, url, headers, body bytes or None, timeout) -> Response. Injected by tests.
Transport = Callable[[str, str, Mapping[str, str], bytes | None, float], Response]


def urllib_transport(
    method: str, url: str, headers: Mapping[str, str], data: bytes | None, timeout: float
) -> Response:
    request = urllib.request.Request(url, data=data, method=method, headers=dict(headers))
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
            return Response(response.status, _decode(raw), dict(response.headers))
    except urllib.error.HTTPError as error:
        return Response(error.code, _decode(error.read()), dict(error.headers or {}))


def _decode(raw: bytes) -> Any:
    if not raw:
        return None
    try:
        return json.loads(raw)
    except ValueError:
        return raw.decode("utf-8", errors="replace")[:2000]


def _header(headers: Mapping[str, str], name: str) -> str | None:
    lowered = name.lower()
    for key, value in headers.items():
        if key.lower() == lowered:
            return value
    return None


#: A project ID inside Google's own words, e.g. "projects/<id>/locations/...".
_PROJECT = re.compile(r"(projects/)[a-z][a-z0-9-]{4,28}[a-z0-9](?![a-z0-9-])")


def _error_of(body: Any) -> tuple[str | None, str]:
    """Google's error status (``NOT_FOUND``, ``ABORTED``…) and message. A message naming the
    project has the ID cut out, because a `GcpError` can reach the room."""

    if isinstance(body, dict):
        error = body.get("error") if isinstance(body.get("error"), dict) else body
        code = error.get("status") or error.get("code")
        message = str(error.get("message") or "")
    else:
        code, message = None, str(body or "")
    return (str(code) if code is not None else None), _PROJECT.sub(r"\1<project>", message)[:500]


def token_reuse_seconds(token: AccessToken, *, ceiling: float = TOKEN_REUSE_SECONDS,
                        now: Callable[[], float] = time.time) -> float:
    """How long `token` may be reused: `ceiling`, or until `TOKEN_EXPIRY_MARGIN_SECONDS` before
    the token's own expiry, if that comes first. A token with no expiry keeps the ceiling."""

    if token.expires_at is None:
        return ceiling
    return max(0.0, min(ceiling, token.expires_at - now() - TOKEN_EXPIRY_MARGIN_SECONDS))


def _rfc3339(moment: datetime) -> str:
    """A timestamp as Google's APIs take it, in UTC with microseconds and a ``Z``."""

    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("a point in time must be timezone-aware")
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _query(**params: Any) -> str:
    """A query string of the given parameters, skipping those that are None."""

    kept = {name: value for name, value in params.items() if value is not None}
    return f"?{urllib.parse.urlencode(kept, doseq=True)}" if kept else ""


class GcpClient:
    """One project, one token source.

    `throttle_waits` is how much longer than its own retries a call waits out a throttle (HTTP 429,
    `request`): none by default. The installer's and the uninstaller's clients take
    `THROTTLE_WAIT_SECONDS`, and `report` prints each of those pauses as a WAIT line.
    """

    def __init__(
        self,
        project: str,
        *,
        token_source: TokenSource,
        transport: Transport = urllib_transport,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        now: Callable[[], float] = time.time,
        throttle_waits: Iterable[float] = (),
        report: Callable[[str], None] | None = None,
        before_write: Callable[[], None] | None = None,
    ) -> None:
        if not project.strip():
            raise ValueError("project is empty")
        self._project = project
        self._project_number: str | None = None
        self._token_source = token_source
        self._transport = transport
        self._sleep = sleep
        self._clock = clock
        self._now = now
        self._throttle_waits = tuple(float(pause) for pause in throttle_waits)
        self._report = report
        self._before_write = before_write
        #: The token in use: the token, when it was minted, and how long it may be reused.
        self._token: tuple[str, float, float] | None = None

    @property
    def project(self) -> str:
        return self._project

    @property
    def throttle_waits(self) -> tuple[float, ...]:
        """The pauses a throttled call waits out once its own retries are spent; empty for a
        client that answers a throttle as soon as those are (the deployed App's)."""

        return self._throttle_waits

    @property
    def project_path(self) -> str:
        return f"projects/{self._project}"

    def _bearer(self) -> str:
        if self._token and self._clock() - self._token[1] < self._token[2]:
            return self._token[0]
        minted = self._token_source()
        self._token = (minted.token, self._clock(), token_reuse_seconds(minted, now=self._now))
        return minted.token

    def request(
        self, method: str, url: str, body: Any = None, *, idempotent: bool = True,
        timeout: float | None = None, verify_delete: VerifiedRead | None = None,
        single_attempt: bool = False,
    ) -> Response:
        """One Google API call, retried on throttling, a front end that answered nothing, and a
        gateway.

        A 502, 503 or 504 is Google's front end saying the service behind it didn't answer in
        time, and an idempotent call is safe to send again; so is a 500 with its error body, as
        boto3 sends 500-504 again. A call that isn't `idempotent` (a Pub/Sub publish, a batch
        create) is retried on throttling alone: a 5xx may mean the first request landed.

        A call that got no answer at all (`_UNANSWERED`) is sent again on the same terms, and a
        read waits `READ_TIMEOUT_SECONDS` for one (`timeout` overrides). Its last failure, or the
        first of a call that isn't idempotent, is a `GcpError` naming the method alone: the URL
        carries the project.

        A 401 drops the token, and the call is sent once more with a new one: a token can run out
        between its own reuse check and Google's, and `gcloud`'s says nothing about when.

        A throttle that outlasts those retries is answered as it stands (the 429), unless the
        client has `throttle_waits`: then each pause is waited out in turn, reported, and the
        call's retries made again, and only a throttle that outlasts every pause is answered.

        `verify_delete` rechecks ownership on every send, including transport and token retries.
        A direct 404 ends the delete without sending it; otherwise use the fresh resource's etag.
        A DELETE without this check and any `single_attempt` mutation leave *all* retries
        to the caller: even a 401 or 429 can outlive the resource it verified.
        """

        data = json.dumps(body).encode() if body is not None else None
        if timeout is None:
            timeout = READ_TIMEOUT_SECONDS if method == "GET" else WRITE_TIMEOUT_SECONDS
        if single_attempt or (method == "DELETE" and verify_delete is None):
            last = self._attempts(method, url, data, idempotent=False, timeout=timeout,
                                  verify_delete=verify_delete, attempts=1)
            if last.status == 401:
                self._token = None
            return last
        pauses = iter(self._throttle_waits)
        while True:
            last = self._attempts(method, url, data, idempotent=idempotent, timeout=timeout,
                                  verify_delete=verify_delete)
            if last.status != 429 or not self._throttle_pause(pauses, last, method, url):
                return last

    def _throttle_pause(self, pauses: Iterator[float], response: Response, method: str,
                        url: str) -> bool:
        """Wait out the next of the client's throttle pauses after `response`'s 429, saying so; or
        False, at once, when there is none left (or the client has none).

        The pause is Google's Retry-After where that asks for longer, up to
        `THROTTLE_PAUSE_CEILING_SECONDS`. The WAIT line names the method and the API's host alone:
        the URL's path carries the project.
        """

        scheduled = next(pauses, None)
        if scheduled is None:
            return False
        asked = _header(response.headers, "Retry-After")
        pause = max(scheduled, min(float(asked), THROTTLE_PAUSE_CEILING_SECONDS)
                    if asked and asked.isdigit() else 0.0)
        if self._report is not None:
            host = urllib.parse.urlsplit(url).hostname or "Google"
            self._report(f"WAIT  {pause:.0f}s for Google, then the {method} to {host} again: "
                         "Google throttled it (HTTP 429)")
        self._sleep(pause)
        return True

    def _attempts(self, method: str, url: str, data: bytes | None, *, idempotent: bool,
                  timeout: float, attempts: int = REQUEST_ATTEMPTS,
                  before_send: Callable[[], float] | None = None,
                  verify_delete: VerifiedRead | None = None) -> Response:
        """One call's own bounded retries (`request`), and its last answer."""

        last: Response | None = None
        reminted = False
        for attempt in range(attempts):
            target = url
            if verify_delete is not None:
                live = verify_delete()
                if live is None:
                    return Response(404, None, {})
                target += _query(etag=live.get("etag"))
            headers = {"Authorization": f"Bearer {self._bearer()}",
                       "Content-Type": "application/json"}
            # A slow token mint must not consume a guest-read slot or move its deadline.
            # Admission can abort before any transport call; that is not a failed send.
            wire_timeout = timeout if before_send is None else min(timeout, before_send())
            # A runner refresh can lose its maintenance lease during a throttle or token
            # refresh. Check each attempt, not just the caller's first submission.
            if method != "GET" and self._before_write is not None:
                self._before_write()
            try:
                last = self._transport(method, target, headers, data, wire_timeout)
            except _UNANSWERED as error:
                if not idempotent or attempt == attempts - 1:
                    raise GcpError(f"Google gave no answer to a {method} "
                                   f"({type(error).__name__})",
                                   code="GCP_TRANSPORT_NO_RESPONSE") from error
                self._sleep(min(2.0 ** attempt, 30.0))
                continue
            if last.status == 401 and not reminted and attempt < attempts - 1:
                self._token, reminted = None, True
                continue
            retryable = last.status == 429 or (
                idempotent and last.status >= 500
                and (last.body is None or last.status in _RETRIED_STATUSES))
            if not retryable or attempt == attempts - 1:
                return last
            wait = _header(last.headers, "Retry-After")
            self._sleep(min(float(wait) if wait and wait.isdigit() else 2.0 ** attempt, 30.0))
        assert last is not None
        return last

    def _read(self, url: str, what: str) -> dict[str, Any] | None:
        """One GET: the resource, None when it does not exist, a `GcpError` otherwise."""

        response = self.request("GET", url)
        if response.status == 404:
            return None
        if response.status != 200 or not isinstance(response.body, dict):
            code, message = _error_of(response.body)
            raise GcpError(f"{what} could not be read: {code or response.status}: {message}",
                           status=response.status, code=code)
        return response.body

    def _list(self, url: str, key: str, what: str, *, pages: int = 50) -> list[dict[str, Any]]:
        """Return a complete listing or raise. A partial prefix cannot prove absence."""

        def incomplete(reason: str) -> GcpError:
            return GcpError(f"{what} could not be listed: {reason}", code="INCOMPLETE_LIST")

        # Google omits empty repeated fields (even {} is a complete empty list).
        # Compute and Storage can return list metadata without an `items` field.
        metadata = {"nextPageToken", "unreachable"}
        if key == "items":
            metadata.update(("kind", "id", "selfLink", "warning", "prefixes", "etag"))
        next_url = url
        seen: set[str] = set()
        items: list[dict[str, Any]] = []
        for _ in range(pages):
            page = self.request("GET", next_url)
            body = page.body
            if (page.status != 200 or not isinstance(body, dict)
                    or {"error", "errors", "code", "status"}.intersection(body)):
                code, message = _error_of(body)
                if page.status == 200 and not code:
                    raise incomplete("invalid response")
                raise GcpError(f"{what} could not be listed: {code or page.status}: {message}",
                               status=page.status, code=code)
            if body.get("unreachable", []) != []:
                raise incomplete("unreachable locations")
            if "warning" in body and (not isinstance(body["warning"], dict)
                                      or body["warning"].get("code") != "NO_RESULTS_ON_PAGE"):
                raise incomplete("unexpected list warning")
            if key not in body and body.keys() - metadata:
                raise incomplete(f"unexpected response for {key}")
            rows = body.get(key, [])
            if not isinstance(rows, list):
                raise incomplete(f"invalid {key} collection")
            for row in rows:
                if not isinstance(row, dict) or not row or "error" in row:
                    raise incomplete(f"invalid {key} entry")
                # Service Networking returns a peering, not a named resource.
                if key == "connections":
                    if not any(isinstance(row.get(k), str) and row[k].strip()
                               for k in ("peering", "network", "service")):
                        raise incomplete("invalid service connection")
                    continue
                # Park cancels known siblings before refusing a nameless active batch.
                # It would skip an ended one entirely, so reject that here.
                if (key == "batches" and "name" not in row and "state" in row
                        and str(row["state"]) not in BATCH_ENDED_STATES):
                    continue
                if not isinstance(row.get("name"), str) or not row["name"].strip():
                    raise incomplete(f"unnamed {key} entry")
            items.extend(rows)
            token = body.get("nextPageToken", "")
            if not isinstance(token, str) or (token and not token.strip()):
                raise incomplete("invalid nextPageToken")
            if not token:
                return items
            if token in seen:
                raise incomplete("repeated nextPageToken")
            seen.add(token)
            # Always append to the original URL. Tokens are opaque, not query fragments.
            separator = "&" if "?" in url else "?"
            next_url = f"{url}{separator}pageToken={urllib.parse.quote(token, safe='')}"
        raise incomplete(f"page limit ({pages}) reached before the end of the list")

    def _write(self, method: str, url: str, body: Any, what: str, *,
               idempotent: bool = True) -> dict[str, Any]:
        """One write that answers with a body (an operation, a version, a message list)."""

        response = self.request(method, url, body, idempotent=idempotent)
        if response.status not in (200, 201) or not isinstance(response.body, dict):
            code, message = _error_of(response.body)
            # A refusal proves nothing about an earlier send that got a 5xx or no answer.
            # Non-idempotent writes retry only explicit throttles and authentication refusals.
            raise GcpError(f"{what} was refused: {code or response.status}: {message}",
                           status=response.status, code=code,
                           write_refused=not idempotent and response.status in (400, 401, 403, 429))
        return response.body

    # Long-running operations -----------------------------------------------------------------

    def wait_operation(
        self, api: str, operation: Mapping[str, Any], *, bound_seconds: float
    ) -> tuple[str, Any]:
        """Follow a ``google.longrunning.Operation`` to its end.

        Returns ``("Succeeded", response)``, ``("Failed", error)`` or ``("Timeout", body)``; the
        caller decides what a failure means (a restore refused for its point is not a broken
        installation). `api` is the service's base URL, which the operation's ``name`` is under.
        """

        body: Any = dict(operation)
        name = str(body.get("name") or "")
        if not name:
            raise GcpError("Google answered with no operation to follow")
        started = self._clock()
        while True:
            if body.get("done"):
                if body.get("error"):
                    return "Failed", body["error"]
                return "Succeeded", body.get("response")
            if self._clock() - started >= bound_seconds:
                return "Timeout", body
            self._sleep(OPERATION_POLL_SECONDS)
            polled = self.request("GET", f"{api}/{name}")
            if polled.status == 200 and isinstance(polled.body, dict):
                body = polled.body

    def operation_state(self, api: str, operation: Mapping[str, Any]) -> tuple[str, Any]:
        """Where a ``google.longrunning.Operation`` stands now: one read, and no wait.

        Returns ``("Running", body)``, ``("Succeeded", response)`` or ``("Failed", error)``, the
        ends `wait_operation` names. The operation is read once by its ``name``, unless the
        mapping given already says it is ``done``. A caller that has other work between reads
        uses this: Round 5's setup asks the runner's gate between them, and the instance record
        shows the pool switch only once its operation has ended (FINDINGS 61).

        A read that fails (no answer, or anything but a 200 with a body) is "not known yet" and
        answers ``("Running", <the mapping given>)``, never a failure of the operation: only the
        operation's own ``error`` says that.
        """

        body: Any = dict(operation)
        name = str(body.get("name") or "")
        if not name:
            raise GcpError("Google answered with no operation to follow")
        if not body.get("done"):
            try:
                polled = self.request("GET", f"{api}/{name}")
            except GcpError:
                return "Running", body
            if polled.status != 200 or not isinstance(polled.body, dict):
                return "Running", body
            body = polled.body
        if not body.get("done"):
            return "Running", body
        if body.get("error"):
            return "Failed", body["error"]
        return "Succeeded", body.get("response")

    def wait_compute_operation(
        self, operation: Mapping[str, Any], *, bound_seconds: float
    ) -> tuple[str, Any]:
        """Follow a Compute operation (``status`` RUNNING or DONE, ``selfLink``) to its end."""

        body: Any = dict(operation)
        link = str(body.get("selfLink") or "")
        if not link:
            raise GcpError("Compute answered with no operation to follow")
        started = self._clock()
        while True:
            if body.get("status") == "DONE":
                if body.get("error"):
                    return "Failed", body["error"]
                return "Succeeded", body
            if self._clock() - started >= bound_seconds:
                return "Timeout", body
            self._sleep(OPERATION_POLL_SECONDS)
            polled = self.request("GET", link)
            if polled.status == 200 and isinstance(polled.body, dict):
                body = polled.body

    # AlloyDB -----------------------------------------------------------------------------------

    def location_path(self, region: str) -> str:
        return f"{self.project_path}/locations/{region}"

    def cluster_path(self, region: str, cluster: str) -> str:
        return f"{self.location_path(region)}/clusters/{cluster}"

    def instance_path(self, region: str, cluster: str, instance: str) -> str:
        return f"{self.cluster_path(region, cluster)}/instances/{instance}"

    def get_cluster(self, region: str, cluster: str) -> dict[str, Any] | None:
        return self._read(f"{ALLOYDB}/{self.cluster_path(region, cluster)}", f"cluster {cluster}")

    def get_instance(self, region: str, cluster: str, instance: str) -> dict[str, Any] | None:
        return self._read(f"{ALLOYDB}/{self.instance_path(region, cluster, instance)}",
                          f"instance {instance}")

    def cluster_root_certificates(
        self, region: str, cluster: str, instance: str
    ) -> Iterator[str]:
        """The root CA certificates AlloyDB offers for a cluster's instance, as PEM, in the order
        to try them: the cluster's ``certificateAuthorityInfo.rootCaCert``, then the instance's
        ``connectionInfo.pemCertificateChain`` as one bundle. Only the v1beta API returns either.

        Each is read only when it is asked for: a caller the cluster's root satisfies never makes
        the second read, so nothing about that read can stop it. Anything absent, empty or without
        a certificate is skipped, and so is a duplicate (the chain held the cluster's root alone
        on 2026-12-09); a read that answers 404 adds nothing.
        """

        def pem(text: Any) -> str | None:
            if not isinstance(text, str) or "BEGIN CERTIFICATE" not in text:
                return None
            return text.strip() + "\n"

        found = self._read(f"{ALLOYDB_V1BETA}/{self.cluster_path(region, cluster)}",
                           f"cluster {cluster}") or {}
        authority = found.get("certificateAuthorityInfo")
        root = pem(authority.get("rootCaCert") if isinstance(authority, dict) else None)
        if root is not None:
            yield root
        info = self._read(f"{ALLOYDB_V1BETA}/{self.instance_path(region, cluster, instance)}"
                          "/connectionInfo", f"instance {instance}'s connection info") or {}
        chain = info.get("pemCertificateChain")
        held = [item.strip() for item in chain if isinstance(item, str)
                and "BEGIN CERTIFICATE" in item] if isinstance(chain, list) else []
        bundle = pem("\n".join(held))
        if bundle is not None and bundle != root:
            yield bundle

    def list_clusters(self, region: str) -> list[dict[str, Any]]:
        return self._list(f"{ALLOYDB}/{self.location_path(region)}/clusters", "clusters",
                          f"the clusters in {region}")

    def create_cluster(self, region: str, cluster: str, body: Mapping[str, Any]) -> dict[str, Any]:
        """Start creating a cluster; the operation is returned for `wait_operation`."""

        return self._write("POST", f"{ALLOYDB}/{self.location_path(region)}/clusters"
                           f"{_query(clusterId=cluster)}", dict(body), f"cluster {cluster}")

    def restore_cluster(
        self, region: str, cluster: str, *, source_cluster: str, point_in_time: datetime,
        cluster_body: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Start a point-in-time restore of `source_cluster` into a new cluster named `cluster`.

        The restore request is itself the eligibility test (FINDINGS 25): a point AlloyDB cannot
        serve is refused by the operation, never by this call, so the caller reads the operation's
        error and steps back.
        """

        # AlloyDB's RestoreClusterRequest names the source `continuousBackupSource`. Run 4 of the
        # first live install (2026-11-10) sent it as `pointInTime` and every restore was refused
        # with `INVALID_ARGUMENT: Unknown name "pointInTime"`.
        body = {
            "continuousBackupSource": {
                "cluster": self.cluster_path(region, source_cluster),
                "pointInTime": _rfc3339(point_in_time),
            },
            "clusterId": cluster,
            "cluster": dict(cluster_body),
        }
        return self._write("POST", f"{ALLOYDB}/{self.location_path(region)}/clusters:restore",
                           body, f"the restore of {source_cluster} into {cluster}")

    def create_instance(
        self, region: str, cluster: str, instance: str, body: Mapping[str, Any]
    ) -> dict[str, Any]:
        return self._write("POST", f"{ALLOYDB}/{self.cluster_path(region, cluster)}/instances"
                           f"{_query(instanceId=instance)}", dict(body), f"instance {instance}")

    def patch_instance(
        self, region: str, cluster: str, instance: str, body: Mapping[str, Any], *,
        update_mask: Iterable[str], bound_seconds: float = OPERATION_QUEUE_BOUND_SECONDS,
        validate_only: bool = False,
    ) -> dict[str, Any]:
        """Update an instance's fields named in `update_mask`, waiting out a queue refusal.

        AlloyDB runs one operation per instance at a time and refuses a second with ``ABORTED``,
        "unable to queue the operation" (FINDINGS 26). Nothing ran, so the same PATCH is sent
        again every `OPERATION_QUEUE_RETRY_SECONDS` within `bound_seconds`.

        With `validate_only`, AlloyDB checks the request without running it (``validateOnly``):
        a valid one answers an empty, finished operation and changes nothing.
        """

        query = _query(updateMask=",".join(update_mask),
                       validateOnly="true" if validate_only else None)
        url = f"{ALLOYDB}/{self.instance_path(region, cluster, instance)}{query}"
        refused = "'s update did not validate" if validate_only else " was not updated"
        started = self._clock()
        while True:
            response = self.request("PATCH", url, dict(body))
            if response.status == 200 and isinstance(response.body, dict):
                return response.body
            code, message = _error_of(response.body)
            queued = code == "ABORTED" or "unable to queue" in message.lower()
            if not queued or self._clock() - started >= bound_seconds:
                raise GcpError(f"instance {instance}{refused}: {code or response.status}: "
                               f"{message}", status=response.status, code=code)
            self._sleep(OPERATION_QUEUE_RETRY_SECONDS)

    @staticmethod
    def _connection_pool_patch(
        *, enabled: bool, max_client_connections: int | None, pool_mode: str,
    ) -> dict[str, Any]:
        """The instance PATCH body that switches the managed connection pool, in the v1 API's
        grammar (FINDINGS 60: each shape this builds was validated by AlloyDB itself).

        ``ConnectionPoolConfig`` has no ``poolMode`` field: the pool's settings are its ``flags``,
        under the names gcloud gives them with underscores (``max_client_connections``,
        ``pool_mode``), each value a string, and the mode lowercase. Switched on, a flag goes in
        only for a value given; switched off, ``enabled`` alone.
        """

        mode = pool_mode.lower()
        if mode not in POOL_MODES:
            raise ValueError(f"pool_mode must be one of {sorted(POOL_MODES)}, not {pool_mode!r}")
        if not enabled:
            return {"connectionPoolConfig": {"enabled": False}}
        flags: dict[str, str] = {}
        if max_client_connections is not None:
            if max_client_connections <= 0:
                raise ValueError("max_client_connections must be positive")
            flags["max_client_connections"] = str(max_client_connections)
        flags["pool_mode"] = mode
        return {"connectionPoolConfig": {"enabled": True, "flags": flags}}

    def set_connection_pooling(
        self, region: str, cluster: str, instance: str, *, enabled: bool,
        max_client_connections: int | None = None, pool_mode: str = "transaction",
    ) -> dict[str, Any]:
        """Switch the instance's managed connection pool on, with its client ceiling and mode in
        the same call (Phase 0 measured about 2 min 20 s, with no restart), or off.

        The ceiling and the mode are the pool's flags, ``max_client_connections`` and a lowercase
        ``pool_mode`` (`_connection_pool_patch`). The first live bouts sent ``poolMode`` and
        ``max_client_conn`` instead, and AlloyDB refused every switch with a 400 (FINDINGS 60).
        """

        body = self._connection_pool_patch(enabled=enabled, pool_mode=pool_mode,
                                           max_client_connections=max_client_connections)
        return self.patch_instance(region, cluster, instance, body,
                                   update_mask=("connectionPoolConfig",))

    def validate_connection_pooling(
        self, region: str, cluster: str, instance: str, *, enabled: bool,
        max_client_connections: int | None = None, pool_mode: str = "transaction",
    ) -> None:
        """Have AlloyDB check a pool switch without running it: `set_connection_pooling`'s exact
        request, sent with ``validateOnly=true``.

        A valid request answers 200 with an empty, finished operation and changes nothing. A
        malformed one meets the 400 the switch itself would, raised as a `GcpError` carrying the
        API's message, so the install proves the bell's switch before any bout sends it.
        """

        body = self._connection_pool_patch(enabled=enabled, pool_mode=pool_mode,
                                           max_client_connections=max_client_connections)
        self.patch_instance(region, cluster, instance, body,
                            update_mask=("connectionPoolConfig",), validate_only=True)

    def delete_cluster(
        self, region: str, cluster: str, *, force: bool = True, etag: str | None = None
    ) -> dict[str, Any] | None:
        """Send once. Even a throttle requires a new check of the cluster and its children."""

        query = _query(force="true" if force else None, etag=etag)
        response = self.request("DELETE", f"{ALLOYDB}/{self.cluster_path(region, cluster)}{query}",
                                idempotent=False)
        if response.status == 404:
            return None
        if response.status != 200 or not isinstance(response.body, dict):
            code, message = _error_of(response.body)
            asked = _header(response.headers, "Retry-After")
            delay = (min(float(asked), THROTTLE_PAUSE_CEILING_SECONDS)
                     if asked and asked.isdigit() else 0.0)
            raise GcpError(f"cluster {cluster} was not deleted: {code or response.status}: "
                           f"{message}", status=response.status, code=code, retry_after=delay)
        return response.body

    def backup_path(self, region: str, backup: str) -> str:
        return f"{self.location_path(region)}/backups/{backup}"

    def get_backup(self, region: str, backup: str) -> dict[str, Any] | None:
        return self._read(f"{ALLOYDB}/{self.backup_path(region, backup)}", f"backup {backup}")

    def list_backups(self, region: str, *, pages: int = 20) -> list[dict[str, Any]]:
        """Every AlloyDB backup in the region, whatever took it: each with its ``name``, ``type``
        (``AUTOMATED``, ``CONTINUOUS`` or ``ON_DEMAND``), ``state``, ``clusterName``,
        ``createTime`` and, when it has any, ``labels`` (a continuous backup has none).

        A backup outlives its cluster, so this list is how the uninstall finds what a destroyed
        cluster left. Five hundred to a page, which AlloyDB accepted (2026-11-11).
        """

        return self._list(f"{ALLOYDB}/{self.location_path(region)}/backups{_query(pageSize=500)}",
                          "backups", f"the backups in {region}", pages=pages)

    def delete_backup(
        self, region: str, backup: str, *, verify: VerifiedRead,
        bound_seconds: float = OPERATION_QUEUE_BOUND_SECONDS,
    ) -> dict[str, Any] | None:
        """Start deleting a backup; the operation is returned for `wait_operation`, None when the
        backup is already gone. `verify` must read the live backup and verify it against the
        original selection before each attempt; the short ID alone can be reused.

        A refusal to queue (``ABORTED``) means nothing ran, as on an instance (FINDINGS 26), so the
        same DELETE is sent again every `OPERATION_QUEUE_RETRY_SECONDS` within `bound_seconds`, as
        `patch_instance` does. Any other refusal is a `GcpError` carrying Google's status.
        """

        if not callable(verify):
            raise ValueError("a backup delete requires a live ownership check")
        url = f"{ALLOYDB}/{self.backup_path(region, backup)}"
        started = self._clock()
        while True:
            response = self.request("DELETE", url, verify_delete=verify)
            if response.status == 404:
                return None
            if response.status == 200 and isinstance(response.body, dict):
                return response.body
            code, message = _error_of(response.body)
            queued = code == "ABORTED" or "unable to queue" in message.lower()
            if not queued or self._clock() - started >= bound_seconds:
                raise GcpError(f"backup {backup} was not deleted: {code or response.status}: "
                               f"{message}", status=response.status, code=code)
            self._sleep(OPERATION_QUEUE_RETRY_SECONDS)

    # Compute Engine ----------------------------------------------------------------------------

    def compute_instance_path(self, zone: str, name: str) -> str:
        return f"{self.project_path}/zones/{zone}/instances/{name}"

    def get_compute_instance(self, zone: str, name: str) -> dict[str, Any] | None:
        return self._read(f"{COMPUTE}/{self.compute_instance_path(zone, name)}", f"VM {name}")

    def set_metadata_item(self, zone: str, name: str, key: str, value: str) -> dict[str, Any]:
        """Write one metadata item on a VM, keeping the others: the Round 5 request channel.

        Compute's ``setMetadata`` replaces the whole map under its fingerprint, so the VM is read
        first and the item merged in. Returns the Compute operation.
        """

        current = self.get_compute_instance(zone, name)
        if current is None:
            raise GcpError(f"VM {name} does not exist")
        metadata = current.get("metadata") if isinstance(current.get("metadata"), dict) else {}
        items = [item for item in metadata.get("items") or []
                 if isinstance(item, dict) and item.get("key") != key]
        items.append({"key": key, "value": value})
        body = {"fingerprint": metadata.get("fingerprint"), "items": items}
        url = f"{COMPUTE}/{self.compute_instance_path(zone, name)}/setMetadata"
        return self._write("POST", url, body, f"VM {name}'s metadata")

    def reset_instance(self, zone: str, name: str) -> dict[str, Any]:
        return self._write("POST", f"{COMPUTE}/{self.compute_instance_path(zone, name)}/reset",
                           None, f"the reset of VM {name}")

    def guest_attributes(self, zone: str, name: str, namespace: str, *,
                         timeout: float = READ_TIMEOUT_SECONDS,
                         before_send: Callable[[], float] | None = None) -> dict[str, str]:
        """The VM's guest attributes under `namespace`, by key: the Round 5 reply channel.

        Empty when the VM has written none there yet (Compute answers 404 for an unknown path).

        At most one send. `RunnerChannel` owns the per-VM read budget and the reply deadline:
        even an internal retry would spend a read it cannot see. After authentication,
        `before_send` reserves the slot and returns the remaining timeout, or raises to stop.
        Pass Retry-After through and drop a rejected token for the next permitted attempt.
        """

        response = self._attempts(
            "GET", f"{COMPUTE}/{self.compute_instance_path(zone, name)}"
            f"/getGuestAttributes{_query(queryPath=f'{namespace}/')}", None, idempotent=True,
            timeout=min(timeout, READ_TIMEOUT_SECONDS), attempts=1, before_send=before_send)
        if response.status == 404:
            return {}
        if response.status != 200 or not isinstance(response.body, dict):
            if response.status == 401:
                self._token = None
            asked = _header(response.headers, "Retry-After")
            delay = (min(float(asked), THROTTLE_PAUSE_CEILING_SECONDS)
                     if asked and asked.isdigit() else 0.0)
            code, message = _error_of(response.body)
            raise GcpError(f"VM {name}'s guest attributes could not be read: "
                           f"{code or response.status}: {message}", status=response.status,
                           code=code, retry_after=delay)
        value = response.body.get("queryValue")
        items = value.get("items") if isinstance(value, dict) else None
        return {str(item["key"]): str(item.get("value", ""))
                for item in items or [] if isinstance(item, dict) and item.get("key")}

    # Secret Manager ----------------------------------------------------------------------------

    def access_secret(self, secret: str, version: str = "latest") -> str:
        """The secret's payload, as text. The payload is never put in a message."""

        body = self._read(f"{SECRET_MANAGER}/{self.project_path}/secrets/{secret}/versions/"
                          f"{version}:access", f"secret {secret}")
        if body is None:
            # Google answers an absent version with 404; carry it, so a caller that treats an
            # empty secret as "nothing published yet" can tell it from a refusal (run 11,
            # 2026-11-10).
            raise GcpError(f"secret {secret} has no version {version}", status=404)
        payload = body.get("payload") if isinstance(body.get("payload"), dict) else {}
        data = payload.get("data")
        if not isinstance(data, str):
            raise GcpError(f"secret {secret} answered without a payload")
        return base64.b64decode(data).decode("utf-8")

    def add_secret_version(self, secret: str, data: str) -> str:
        """Add a version to an existing secret; returns the version's name."""

        body = {"payload": {"data": base64.b64encode(data.encode("utf-8")).decode("ascii")}}
        added = self._write("POST", f"{SECRET_MANAGER}/{self.project_path}/secrets/{secret}"
                            ":addVersion", body, f"secret {secret}'s new version",
                            idempotent=False)
        return str(added.get("name") or "")

    # Pub/Sub -----------------------------------------------------------------------------------

    def publish(
        self, topic: str, data: bytes, attributes: Mapping[str, str] | None = None
    ) -> list[str]:
        """Publish one message; returns its ID. Not idempotent: a 5xx may have landed it."""

        message: dict[str, Any] = {"data": base64.b64encode(data).decode("ascii")}
        if attributes:
            message["attributes"] = dict(attributes)
        published = self._write("POST", f"{PUBSUB}/{self.project_path}/topics/{topic}:publish",
                                {"messages": [message]}, f"a message on {topic}",
                                idempotent=False)
        return [str(item) for item in published.get("messageIds") or []]

    def pull(self, subscription: str, *, max_messages: int = 10) -> list[dict[str, Any]]:
        """Pull up to `max_messages`; each item carries ``ackId`` and a ``message`` whose
        ``data`` is decoded to bytes."""

        pulled = self._write("POST", f"{PUBSUB}/{self.project_path}/subscriptions/{subscription}"
                             ":pull", {"maxMessages": max_messages},
                             f"messages on {subscription}")
        received: list[dict[str, Any]] = []
        for item in pulled.get("receivedMessages") or []:
            if not isinstance(item, dict):
                continue
            message = dict(item.get("message") or {})
            if isinstance(message.get("data"), str):
                message["data"] = base64.b64decode(message["data"])
            received.append({"ackId": item.get("ackId"), "message": message})
        return received

    def acknowledge(self, subscription: str, ack_ids: Iterable[str]) -> None:
        ids = [str(item) for item in ack_ids]
        if not ids:
            return
        self._write("POST", f"{PUBSUB}/{self.project_path}/subscriptions/{subscription}"
                    ":acknowledge", {"ackIds": ids}, f"the acknowledgement on {subscription}")

    # Cloud Asset Inventory ---------------------------------------------------------------------

    def search_resources(
        self, *, query: str, asset_types: Iterable[str] = (), pages: int = 50
    ) -> list[dict[str, Any]]:
        """Every resource in the project matching `query` (e.g. ``labels.anti-demo-run-id=…``)."""

        url = (f"{CLOUD_ASSET}/{self.project_path}:searchAllResources"
               f"{_query(query=query, assetTypes=list(asset_types) or None, pageSize=500)}")
        return self._list(url, "results", "the project's resources", pages=pages)

    # Service Usage -----------------------------------------------------------------------------

    def service_enabled(self, service: str) -> bool:
        body = self._read(f"{SERVICE_USAGE}/{self.project_path}/services/{service}",
                          f"service {service}")
        return body is not None and body.get("state") == "ENABLED"

    # Service Networking ------------------------------------------------------------------------

    def service_connections(self, network: str) -> list[dict[str, Any]]:
        """The Private Services Access connections on `network` (AlloyDB's private addresses)."""

        url = (f"{SERVICE_NETWORKING}/services/servicenetworking.googleapis.com/connections"
               f"{_query(network=f'{self.project_path}/global/networks/{network}')}")
        return self._list(url, "connections", f"the service connections on {network}")

    # Datastream --------------------------------------------------------------------------------

    def get_stream(self, region: str, stream: str) -> dict[str, Any] | None:
        return self._read(f"{DATASTREAM}/{self.location_path(region)}/streams/{stream}",
                          f"stream {stream}")

    def set_stream_state(self, region: str, stream: str, state: str) -> dict[str, Any]:
        """Start the stream (``RUNNING``) or pause it (``PAUSED``); returns the operation."""

        if state not in ("RUNNING", "PAUSED"):
            raise ValueError(f"a stream is set RUNNING or PAUSED, not {state!r}")
        # Never replay an ambiguous start: park must account for exactly one activation.
        return self._write("PATCH", f"{DATASTREAM}/{self.location_path(region)}/streams/{stream}"
                           f"{_query(updateMask='state')}", {"state": state},
                           f"stream {stream}'s state", idempotent=state == "PAUSED")

    # Serverless for Apache Spark ---------------------------------------------------------------

    def create_batch(self, region: str, batch: str, body: Mapping[str, Any]) -> dict[str, Any]:
        """Submit a batch; not idempotent, so never sent twice on a silent server error."""

        return self._write("POST", f"{DATAPROC}/{self.location_path(region)}/batches"
                           f"{_query(batchId=batch)}", dict(body), f"batch {batch}",
                           idempotent=False)

    def get_batch(self, region: str, batch: str) -> dict[str, Any] | None:
        return self._read(f"{DATAPROC}/{self.location_path(region)}/batches/{batch}",
                          f"batch {batch}")

    def list_batches(self, region: str, *, filter: str | None = None,
                     pages: int = 1_000) -> list[dict[str, Any]]:
        """The region's batches, newest first, narrowed by Dataproc's filter grammar (for one
        installation: ``labels.anti-demo-run-id = <run>``).

        Ended records accumulate until uninstall. Allow 100,000 records at full pages without
        filtering out unfamiliar states or treating a truncated history as evidence of a park.
        """

        url = (f"{DATAPROC}/{self.location_path(region)}/batches"
               f"{_query(filter=filter, pageSize=100, orderBy='create_time desc')}")
        return self._list(url, "batches", f"the batches in {region}", pages=pages)

    def cancel_batch(self, region: str, batch: str) -> bool:
        """Cancel a batch still running, through the operation Dataproc runs it as. False when the
        batch is gone or has ended (its operation is done, so there is nothing to cancel)."""

        current = self.get_batch(region, batch)
        if current is None or current.get("state") in BATCH_ENDED_STATES:
            return False
        operation = str(current.get("operation") or "")
        if not operation:
            raise GcpError(f"batch {batch} names no operation to cancel")
        response = self.request("POST", f"{DATAPROC}/{operation}:cancel", {},
                                idempotent=False, single_attempt=True)
        if response.status in (200, 404):
            return response.status == 200
        code, message = _error_of(response.body)
        raise GcpError(f"batch {batch} was not cancelled: {code or response.status}: {message}",
                       status=response.status, code=code)

    def delete_batch(self, region: str, batch: str) -> bool:
        """Delete an ended batch's record; False when it is already gone."""

        response = self.request("DELETE", f"{DATAPROC}/{self.location_path(region)}/batches/"
                                f"{batch}")
        if response.status == 404:
            return False
        if response.status != 200:
            code, message = _error_of(response.body)
            raise GcpError(f"batch {batch} was not deleted: {code or response.status}: {message}",
                           status=response.status, code=code)
        return True

    # Datastream --------------------------------------------------------------------------------

    def connection_profile_path(self, region: str, profile: str) -> str:
        return f"{self.location_path(region)}/connectionProfiles/{profile}"

    def stream_path(self, region: str, stream: str) -> str:
        return f"{self.location_path(region)}/streams/{stream}"

    def get_connection_profile(self, region: str, profile: str) -> dict[str, Any] | None:
        return self._read(f"{DATASTREAM}/{self.connection_profile_path(region, profile)}",
                          f"connection profile {profile}")

    def create_connection_profile(
        self, region: str, profile: str, body: Mapping[str, Any]
    ) -> dict[str, Any]:
        """Start creating a connection profile (Datastream validates it as it does); the
        operation is returned for `wait_operation`. The body may carry a password: it is sent once
        and never logged, as the installer's other secrets are."""

        return self._write("POST", f"{DATASTREAM}/{self.location_path(region)}/connectionProfiles"
                           f"{_query(connectionProfileId=profile)}", dict(body),
                           f"connection profile {profile}", idempotent=False)

    def delete_connection_profile(self, region: str, profile: str) -> dict[str, Any] | None:
        """Start deleting a connection profile; None when it is already gone."""

        response = self.request("DELETE",
                                f"{DATASTREAM}/{self.connection_profile_path(region, profile)}")
        if response.status == 404:
            return None
        if response.status != 200 or not isinstance(response.body, dict):
            code, message = _error_of(response.body)
            raise GcpError(f"connection profile {profile} was not deleted: "
                           f"{code or response.status}: {message}", status=response.status,
                           code=code)
        return response.body

    def list_connection_profiles(self, region: str) -> list[dict[str, Any]]:
        return self._list(f"{DATASTREAM}/{self.location_path(region)}/connectionProfiles",
                          "connectionProfiles", f"the connection profiles in {region}")

    def create_stream(self, region: str, stream: str, body: Mapping[str, Any]) -> dict[str, Any]:
        """Start creating a stream. The create returns long before the stream exists (FINDINGS
        19), so the operation is returned for `wait_operation` and nothing touches the stream's
        state until it has finished."""

        return self._write("POST", f"{DATASTREAM}/{self.location_path(region)}/streams"
                           f"{_query(streamId=stream)}", dict(body), f"stream {stream}",
                           idempotent=False)

    def delete_stream(self, region: str, stream: str) -> dict[str, Any] | None:
        """Start deleting a stream; None when it is already gone."""

        response = self.request("DELETE", f"{DATASTREAM}/{self.stream_path(region, stream)}")
        if response.status == 404:
            return None
        if response.status != 200 or not isinstance(response.body, dict):
            code, message = _error_of(response.body)
            raise GcpError(f"stream {stream} was not deleted: {code or response.status}: "
                           f"{message}", status=response.status, code=code)
        return response.body

    def list_streams(self, region: str) -> list[dict[str, Any]]:
        return self._list(f"{DATASTREAM}/{self.location_path(region)}/streams", "streams",
                          f"the streams in {region}")

    def fetch_datastream_static_ips(self, region: str) -> list[str]:
        """Datastream's egress addresses for the region (five /32s), which the r6 instance's
        authorized networks must carry for the stream to reach it over its public address."""

        body = self._read(f"{DATASTREAM}/{self.location_path(region)}:fetchStaticIps",
                          f"Datastream's addresses in {region}")
        if body is None:
            raise GcpError(f"Datastream has no addresses for {region}")
        return [str(item) for item in body.get("staticIps") or []]

    # Cloud Storage objects and bucket IAM ------------------------------------------------------

    def get_object(self, bucket: str, name: str) -> dict[str, Any] | None:
        """An object's metadata (``size``, ``md5Hash``, ``timeCreated``); None when absent."""

        return self._read(f"{STORAGE}/b/{bucket}/o/{urllib.parse.quote(name, safe='')}",
                          f"object {name}")

    def list_objects(self, bucket: str, prefix: str, *, pages: int = 20) -> list[dict[str, Any]]:
        """The objects under `prefix`, each with its name, size and ``timeCreated``."""

        fields = "items(name,size,timeCreated,updated),nextPageToken"
        url = f"{STORAGE}/b/{bucket}/o{_query(prefix=prefix, fields=fields, maxResults=1000)}"
        return self._list(url, "items", f"the objects under {prefix}", pages=pages)

    def upload_object(
        self, bucket: str, name: str, data: bytes, *,
        content_type: str = "application/octet-stream",
    ) -> dict[str, Any]:
        """Write one object (a job file, a jar), replacing any object of that name. Returns its
        metadata. Retried as a write is: on throttling and a front end that didn't answer; and a
        throttle that outlasts those retries is waited out as `request` waits one out, by a
        client with `throttle_waits`."""

        url = f"{STORAGE_UPLOAD}/b/{bucket}/o{_query(uploadType='media', name=name)}"
        pauses = iter(self._throttle_waits)
        while True:
            last: Response | None = None
            for attempt in range(REQUEST_ATTEMPTS):
                headers = {"Authorization": f"Bearer {self._bearer()}",
                           "Content-Type": content_type, "Content-Length": str(len(data))}
                if self._before_write is not None:
                    self._before_write()
                try:
                    last = self._transport("POST", url, headers, data, WRITE_TIMEOUT_SECONDS)
                except _UNANSWERED as error:
                    if attempt == REQUEST_ATTEMPTS - 1:
                        raise GcpError(f"Google gave no answer to the upload of {name} "
                                       f"({type(error).__name__})") from error
                    self._sleep(min(2.0 ** attempt, 30.0))
                    continue
                if last.status == 401 and attempt < REQUEST_ATTEMPTS - 1:
                    self._token = None
                    continue
                if last.status == 200 and isinstance(last.body, dict):
                    return last.body
                retryable = last.status == 429 or last.status in _RETRIED_STATUSES
                if retryable and attempt < REQUEST_ATTEMPTS - 1:
                    self._sleep(min(2.0 ** attempt, 30.0))
                    continue
                break
            assert last is not None
            if last.status != 429 or not self._throttle_pause(pauses, last, "POST", url):
                break
        code, message = _error_of(last.body)
        raise GcpError(f"object {name} was not uploaded: {code or last.status}: {message}",
                       status=last.status, code=code)

    def bucket_iam_policy(self, bucket: str) -> dict[str, Any]:
        """The bucket's IAM policy (version 3), with the ``etag`` a set must carry back."""

        body = self._read(f"{STORAGE}/b/{bucket}/iam{_query(optionsRequestedPolicyVersion=3)}",
                          f"bucket {bucket}'s IAM policy")
        if body is None:
            raise GcpError(f"bucket {bucket} does not exist")
        return body

    def set_bucket_iam_policy(self, bucket: str, policy: Mapping[str, Any]) -> dict[str, Any]:
        """Replace the bucket's IAM policy under the etag of the policy that was read."""

        return self._write("PUT", f"{STORAGE}/b/{bucket}/iam", dict(policy),
                           f"bucket {bucket}'s IAM policy")

    def project_number(self) -> str:
        """Resolve the immutable number once per client, never caching a failed lookup."""

        if self._project_number is None:
            body = self._read(f"{CLOUD_RESOURCE_MANAGER}/{self.project_path}", "the project") or {}
            number = str(body.get("projectNumber", ""))
            if ({"error", "errors", "code", "status"}.intersection(body)
                    or body.get("projectId", self.project) != self.project
                    or not re.fullmatch("[1-9][0-9]*", number)):
                raise GcpError("the project's number could not be read")
            self._project_number = number
        return self._project_number

    # Names, labels and bindings: the inventory, the lease and ALL GONE -------------------------

    def get_resource(self, full_name: str) -> dict[str, Any] | None:
        """A resource by its Cloud Asset full name (``//<service>/<path>``); None when gone."""

        return self._read(api_url(full_name), resource_path(full_name).rsplit("/", 1)[-1])

    def get_network(self, name: str) -> dict[str, Any] | None:
        return self._read(f"{COMPUTE}/{self.project_path}/global/networks/{name}",
                          f"network {name}")

    def get_subnetwork(self, region: str, name: str) -> dict[str, Any] | None:
        return self._read(f"{COMPUTE}/{self.project_path}/regions/{region}/subnetworks/{name}",
                          f"subnet {name}")

    def get_firewall(self, name: str) -> dict[str, Any] | None:
        return self._read(f"{COMPUTE}/{self.project_path}/global/firewalls/{name}",
                          f"firewall rule {name}")

    def get_router(self, region: str, name: str) -> dict[str, Any] | None:
        return self._read(f"{COMPUTE}/{self.project_path}/regions/{region}/routers/{name}",
                          f"router {name}")

    def get_global_address(self, name: str) -> dict[str, Any] | None:
        return self._read(f"{COMPUTE}/{self.project_path}/global/addresses/{name}",
                          f"global address {name}")

    def list_global_addresses(self, filter: str | None = None, *,
                              pages: int = 20) -> list[dict[str, Any]]:
        """The project's global addresses, each with its ``labels`` and ``labelFingerprint``,
        narrowed by Compute's list filter (AIP-160: a label is a nested field, so one
        installation's are ``labels.anti-demo-run-id="<run>"``).

        Cloud Asset's search refuses the type (the live App, 2026-11-10), so this is how the
        lease and the presence check find the Private Services Access reserved range, whose
        name the manifest doesn't seal."""

        url = f"{COMPUTE}/{self.project_path}/global/addresses{_query(filter=filter)}"
        return self._list(url, "items", "the project's global addresses", pages=pages)

    def get_address(self, region: str, name: str) -> dict[str, Any] | None:
        return self._read(f"{COMPUTE}/{self.project_path}/regions/{region}/addresses/{name}",
                          f"address {name}")

    def get_service_account(self, email: str) -> dict[str, Any] | None:
        return self._read(f"{IAM}/{self.project_path}/serviceAccounts/{email}",
                          f"service account {email}")

    def get_bucket(self, bucket: str) -> dict[str, Any] | None:
        return self._read(f"{STORAGE}/b/{bucket}", f"bucket {bucket}")

    def get_secret(self, secret: str) -> dict[str, Any] | None:
        return self._read(f"{SECRET_MANAGER}/{self.project_path}/secrets/{secret}",
                          f"secret {secret}")

    def get_topic(self, topic: str) -> dict[str, Any] | None:
        return self._read(f"{PUBSUB}/{self.project_path}/topics/{topic}", f"topic {topic}")

    def get_subscription(self, subscription: str) -> dict[str, Any] | None:
        return self._read(f"{PUBSUB}/{self.project_path}/subscriptions/{subscription}",
                          f"subscription {subscription}")

    def project_iam_policy(self) -> dict[str, Any]:
        """The project's IAM policy (version 3, so conditional bindings are read whole): ALL GONE
        looks for the installation's service accounts among its members."""

        return self._write("POST", f"{CLOUD_RESOURCE_MANAGER}/{self.project_path}:getIamPolicy",
                           {"options": {"requestedPolicyVersion": 3}},
                           "the project's IAM policy")

    def patch_alloydb_labels(
        self, path: str, labels: Mapping[str, str], *,
        bound_seconds: float = LABEL_OPERATION_BOUND_SECONDS,
    ) -> None:
        """Replace an AlloyDB cluster's or instance's labels (``updateMask=labels`` replaces the
        whole map, so the caller merges first) and follow the operation to its end."""

        what = path.rsplit("/", 1)[-1]
        operation = self._write("PATCH", f"{ALLOYDB}/{path}{_query(updateMask='labels')}",
                                {"labels": dict(labels)}, f"{what}'s labels")
        state, detail = self.wait_operation(ALLOYDB, operation, bound_seconds=bound_seconds)
        if state == "Succeeded":
            return
        code, message = _error_of(detail) if state == "Failed" else (None, "not done in time")
        raise GcpError(f"{what}'s labels were not updated: {code or state}: {message}", code=code)

    def set_compute_labels(
        self, path: str, labels: Mapping[str, str], *, fingerprint: str
    ) -> dict[str, Any]:
        """Replace a Compute resource's labels (a VM's, an address's) under the fingerprint its
        last read carried; returns the Compute operation."""

        what = path.rsplit("/", 1)[-1]
        return self._write("POST", f"{COMPUTE}/{path}/setLabels",
                           {"labels": dict(labels), "labelFingerprint": fingerprint},
                           f"{what}'s labels")

    def set_global_address_labels(
        self, name: str, labels: Mapping[str, str], *, fingerprint: str
    ) -> dict[str, Any]:
        """Replace a global address's labels (the PSA reserved range's) under the fingerprint its
        last read carried. Returns the global operation unwaited, as `set_compute_labels` returns
        a VM's or a regional address's; `wait_compute_operation` follows it by its ``selfLink``
        for a caller that needs its end."""

        return self._write("POST", f"{COMPUTE}/{self.project_path}/global/addresses/{name}"
                           "/setLabels", {"labels": dict(labels), "labelFingerprint": fingerprint},
                           f"global address {name}'s labels")

    def patch_bucket_labels(self, bucket: str, labels: Mapping[str, str]) -> None:
        """Merge labels into a bucket's: Storage's PATCH leaves the keys it isn't given alone."""

        self._write("PATCH", f"{STORAGE}/b/{bucket}", {"labels": dict(labels)},
                    f"bucket {bucket}'s labels")

    def patch_secret_labels(self, path: str, labels: Mapping[str, str]) -> None:
        """Replace a secret's labels (``updateMask=labels``; the caller merges first)."""

        what = path.rsplit("/", 1)[-1]
        self._write("PATCH", f"{SECRET_MANAGER}/{path}{_query(updateMask='labels')}",
                    {"labels": dict(labels)}, f"secret {what}'s labels")

    def patch_pubsub_labels(self, path: str, labels: Mapping[str, str]) -> None:
        """Replace a topic's or subscription's labels (the update's mask is ``labels``; the caller
        merges first)."""

        kind = "topic" if "/topics/" in path else "subscription"
        what = path.rsplit("/", 1)[-1]
        self._write("PATCH", f"{PUBSUB}/{path}",
                    {kind: {"name": path, "labels": dict(labels)}, "updateMask": "labels"},
                    f"{kind} {what}'s labels")
