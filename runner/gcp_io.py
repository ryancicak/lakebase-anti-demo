"""The runner's Google I/O: its attached service account, its control secret, its control queue, and
the metadata server it is driven through.

The AWS runner reads its lane's control DSN from Secrets Manager and its control events from an SQS
FIFO queue (boto3). On Google the same two reads are Secret Manager and a Pub/Sub pull subscription,
both as the VM's attached service account, over plain HTTPS: the runner's venv carries no Google
SDK (`requirements-round5-gcp.txt`), as the Azure runner carries no azure-identity.

- **The identity** is the metadata server's token for the attached account, at a link-local
  address no other host reaches (`MetadataCredential`).
- **The secret** is one HTTPS read (`secret_manager_secret`). A secret with no version yet reads
  as None: the installer writes it, and an agent started first waits for it, as the AWS agent waits
  out ResourceNotFound.
- **The queue** carries SQS FIFO's guarantees in Pub/Sub's terms (infra/gcp/round5_control.tf): the
  App publishes with the ordering key `<lane>-<job>` (SQS's message group), so a job's events arrive
  in order; exactly-once delivery means a redelivery is never a duplicate the agent has not seen
  (it dedups by event ID in any case); an event the agent leaves undeleted comes back once its
  acknowledgment deadline passes, and its job's later events wait behind it, as a FIFO message group
  waits on its message in flight.
- **The request channel** (Phase 0, FINDINGS 17) is the metadata server too: the App writes a
  request into the VM's metadata, the resident watcher sees it through ``wait_for_change``, and the
  answer goes into the VM's guest attributes, which the App reads through the Compute API. No SSH,
  no key, no inbound port.
- **A guest attribute is exactly ``NAMESPACE/KEY``**, and Compute Engine allows "only letters,
  numerals, underscores (_), and hyphens (-)" in either, with a key of at most 128 bytes ("Set and
  query guest attributes"). A key with a slash is refused with 400 Bad Request: run 9 of the first
  install (2026-11-10) wrote ``anti-demo/watcher/ready`` and its watcher crash-looped on that first
  write, so no answer ever reached the installer. Every key is therefore one segment, made by
  `flat_key` from parts joined with ``__`` (``watcher__ready``, ``<id>__status``,
  ``<id>__o__<i>``), and `_guest_url` refuses anything else before it reaches the metadata server.
  server/gcp_round5_runner.py reads the same keys with its copy of `flat_key`, which its tests pin
  to this one.
"""

from __future__ import annotations

import base64
import gzip
import http.client
import json
import queue as queue_module
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

METADATA_ROOT = "http://metadata.google.internal/computeMetadata/v1"
METADATA_HEADERS = {"Metadata-Flavor": "Google"}
TOKEN_URL = f"{METADATA_ROOT}/instance/service-accounts/default/token"
SECRET_MANAGER = "https://secretmanager.googleapis.com/v1"
PUBSUB = "https://pubsub.googleapis.com/v1"
#: A token this close to expiring is fetched again; the metadata server's are good for an hour.
TOKEN_REFRESH_MARGIN_SECONDS = 300.0
#: Pub/Sub's longest acknowledgment deadline, and the subscription's (round5_control.tf). The agent
#: completes a message only once it is done with it (SQS gave it a 720 s visibility timeout), so a
#: held message's deadline is extended while the agent works.
ACK_DEADLINE_SECONDS = 600
ACK_RENEWAL_SECONDS = 300.0
#: How many times an event is received and left before it is dropped: the AWS edition's control
#: queues' maxReceiveCount. The GCP root has no dead-letter topic yet (infra/gcp, deferred), so the
#: third leave acknowledges the message and says so in the journal.
MAX_RECEIVES = 3
SETTLE_ATTEMPTS = 3
SETTLE_RETRY_SECONDS = 0.5
#: A Pub/Sub or metadata call this much slower than the wait it was given is written to the
#: journal, named (the Azure runner's SERVICE_BUS_SLOW).
SLOW_CALL_SECONDS = 2.0
#: How long one pull may take on the wire. Pub/Sub returns at once when `returnImmediately` is
#: honored and otherwise when a message arrives or its own bound passes; the timeout must outlast
#: that bound, or a message handed to a request the client gave up on waits a whole deadline.
PULL_TIMEOUT_SECONDS = 120.0
#: The least an empty pull on the pump takes: the agent's own long poll.
PUMP_MIN_IDLE_SECONDS = 1.0
#: Same gzip + base64 chunks and 23,040-character ceiling as 96 × 240, but a preflight now
#: normally fits in one PUT. Every chunk also costs a DELETE on the next request.
REPLY_CHUNK_CHARS = 3840
REPLY_MAX_CHUNKS = 6
#: Guest attributes are throttled above three requests a second or ten a minute on one VM.
#: A retry is another request. Let a throttle survive a full minute's window, never indefinitely.
GUEST_PER_SECOND = 3
GUEST_PER_MINUTE = 10
METADATA_RETRY_SECONDS = (1, 2, 4, 8, 16, 30)
GUEST_NAMESPACE = "anti-demo"
REQUEST_KEY = "anti-demo-request"
#: Compute Engine's grammar for a guest attribute's namespace and key: letters, numerals,
#: underscores and hyphens, and a key of at most 128 bytes. One segment each: no slash, no dot.
GUEST_NAMESPACE_NAME = re.compile(r"^[A-Za-z0-9_-]+$")
GUEST_KEY = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
#: One part of a key: letters, numerals and hyphens. No part can hold an underscore, so the
#: separator never appears inside one, and a key reads back into exactly the parts it was made of.
#: A request ID (gcp_runner.REQUEST_ID: lowercase letters, numerals, hyphens) is always one part.
GUEST_KEY_PART = re.compile(r"^[A-Za-z0-9-]+$")
GUEST_KEY_SEPARATOR = "__"


def flat_key(*parts: str) -> str:
    """One guest-attribute key made of `parts`, as a single segment: ``flat_key("watcher",
    "ready")`` is ``watcher__ready``, ``flat_key(<id>, "o", "3")`` is ``<id>__o__3``. A part that
    is not letters, numerals and hyphens, or a key over 128 bytes, is refused here rather than by
    the metadata server."""

    if not parts or any(not isinstance(part, str) or GUEST_KEY_PART.fullmatch(part) is None
                        for part in parts):
        raise ValueError(f"not guest-attribute key parts: {parts!r:.160}")
    key = GUEST_KEY_SEPARATOR.join(parts)
    if GUEST_KEY.fullmatch(key) is None:
        raise ValueError(f"guest-attribute key over 128 bytes: {key[:160]!r}")
    return key


#: The watcher's own attestation (gcp_runner.watch): its boot and pid, and the digest of the
#: Google files it loaded. An earlier answer's cleanup keeps these two and nothing else.
WATCHER_READY_KEY = flat_key("watcher", "ready")
WATCHER_GCP_KEY = flat_key("watcher", "gcp")
WATCHER_KEYS = (WATCHER_READY_KEY, WATCHER_GCP_KEY)
# A gate returns a small verdict. Replace the same slot with "<request id>:<JSON>"
# in one PUT; a 6432 probe must not spend seven guest calls clearing and rewriting it.
GATE_REPLY_KEY = flat_key("gate", "reply")
#: A reply's fields, each `flat_key(<request id>, field)`: its chunks (``o`` and the index), their
#: count, the tail of stderr, and the status, written last, which is what the App waits for.
REPLY_CHUNK, REPLY_COUNT, REPLY_ERROR, REPLY_STATUS = "o", "n", "err", "status"

Opener = Callable[..., Any]


def report_slow(line: str) -> None:
    print(line, file=sys.stderr, flush=True)


@dataclass(frozen=True)
class AccessToken:
    token: str
    expires_at: float


class MetadataCredential:
    """The VM's attached service account, as the metadata server hands it out."""

    def __init__(self, *, opener: Opener = urllib.request.urlopen,
                 clock: Callable[[], float] = time.time) -> None:
        self._open = opener
        self._clock = clock
        self._held: AccessToken | None = None

    def token(self) -> str:
        held = self._held
        if held is not None and held.expires_at - self._clock() > TOKEN_REFRESH_MARGIN_SECONDS:
            return held.token
        request = urllib.request.Request(TOKEN_URL, headers=METADATA_HEADERS)
        with self._open(request, timeout=10) as response:
            body = json.loads(response.read())
        self._held = AccessToken(str(body["access_token"]),
                                 self._clock() + float(body.get("expires_in", 3600)))
        return self._held.token


def google_json(method: str, url: str, token: str, body: Any = None, *,
                opener: Opener = urllib.request.urlopen, timeout: float = 30.0) -> Any:
    """One JSON call to a Google API as `token`. HTTP errors propagate as urllib's."""

    data = json.dumps(body).encode("utf-8") if body is not None else None
    request = urllib.request.Request(
        url, data=data, method=method,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    with opener(request, timeout=timeout) as response:
        raw = response.read()
    return json.loads(raw) if raw else {}


def secret_manager_secret(project: str, name: str, credential: MetadataCredential, *,
                          opener: Opener = urllib.request.urlopen) -> str | None:
    """The secret's latest version, or None while it has none yet."""

    url = (f"{SECRET_MANAGER}/projects/{project}/secrets/{urllib.parse.quote(name, safe='')}"
           f"/versions/latest:access")
    try:
        body = google_json("GET", url, credential.token(), opener=opener, timeout=10)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise
    data = (body.get("payload") or {}).get("data")
    return base64.b64decode(data).decode("utf-8") if data else None


# --- The metadata server: requests in, answers out ------------------------------------------------


class MetadataCalls:
    """One watcher's idempotent metadata operations, never the command they deliver.

    Share both guest-attribute windows across startup, cleanup and successive replies. The
    instance-attribute long poll uses a different endpoint, but can fail in passing too.
    """

    def __init__(self, *, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        self._clock = clock
        self._sleep = sleep
        self._sent: deque[float] = deque(maxlen=GUEST_PER_MINUTE)

    def _pace(self) -> None:
        now = self._clock()
        due = now
        if len(self._sent) >= GUEST_PER_SECOND:
            due = max(due, self._sent[-GUEST_PER_SECOND] + 1)
        if len(self._sent) == GUEST_PER_MINUTE:
            due = max(due, self._sent[0] + 60)
        if due > now:
            self._sleep(due - now)
        self._sent.append(self._clock())

    def send[T](self, operation: Callable[..., T], /, *args: Any, guest: bool = True,
                **kwargs: Any) -> T:
        retries = iter(METADATA_RETRY_SECONDS)
        remaining = sum(METADATA_RETRY_SECONDS)
        while True:
            if guest:
                self._pace()
            try:
                return operation(*args, **kwargs)
            except (OSError, http.client.HTTPException) as error:
                # HTTPError is an OSError too. Bad keys, denied writes and other permanent
                # refusals must not be treated as dropped connections.
                delay = next(retries, None)
                if delay is None:
                    raise
                if isinstance(error, urllib.error.HTTPError):
                    if error.code not in (408, 429, 500, 502, 503, 504):
                        raise
                    asked = (error.headers or {}).get("Retry-After")
                    if asked and asked.isdigit():
                        delay = max(delay, int(asked))
                # Retry-After can spend the backoff budget sooner, never extend it.
                if delay > remaining:
                    raise
                remaining -= delay
                self._sleep(delay)


def instance_attribute(key: str, *, wait_for_change: bool = False, last_etag: str | None = None,
                       timeout_seconds: int = 60,
                       opener: Opener = urllib.request.urlopen) -> tuple[str | None, str | None]:
    """One instance metadata attribute and its ETag; (None, None) while it is unset.

    With `wait_for_change`, the metadata server answers when the value differs from the one under
    `last_etag`, or after `timeout_seconds` with the value as it stands.
    """

    query: dict[str, Any] = {}
    if wait_for_change:
        query.update({"wait_for_change": "true", "timeout_sec": timeout_seconds})
        if last_etag:
            query["last_etag"] = last_etag
    url = f"{METADATA_ROOT}/instance/attributes/{urllib.parse.quote(key, safe='')}"
    if query:
        url += "?" + urllib.parse.urlencode(query)
    request = urllib.request.Request(url, headers=METADATA_HEADERS)
    try:
        with opener(request, timeout=timeout_seconds + 30) as response:
            return response.read().decode("utf-8"), response.headers.get("ETag")
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None, None
        raise


def _guest_namespace_url(namespace: str) -> str:
    if GUEST_NAMESPACE_NAME.fullmatch(namespace) is None:
        raise ValueError(f"not a guest-attribute namespace: {namespace[:160]!r}")
    return f"{METADATA_ROOT}/instance/guest-attributes/{namespace}/"


def _guest_url(namespace: str, key: str) -> str:
    """The metadata server's address for one guest attribute: exactly ``NAMESPACE/KEY``.

    A key with a slash would be a third segment, which the metadata server refuses with 400 (run
    9, 2026-11-10); it is refused here instead, as is anything outside the key grammar."""

    if "/" in key:
        raise ValueError(f"a guest-attribute key is one segment, with no slash: {key[:160]!r}")
    if GUEST_KEY.fullmatch(key) is None:
        raise ValueError(f"not a guest-attribute key: {key[:160]!r}")
    return _guest_namespace_url(namespace) + urllib.parse.quote(key, safe="")


def write_guest_attribute(key: str, value: str, *, namespace: str = GUEST_NAMESPACE,
                          opener: Opener = urllib.request.urlopen) -> None:
    request = urllib.request.Request(_guest_url(namespace, key), data=value.encode("utf-8"),
                                     method="PUT", headers=METADATA_HEADERS)
    with opener(request, timeout=10):
        return


def delete_guest_attribute(key: str, *, namespace: str = GUEST_NAMESPACE,
                           opener: Opener = urllib.request.urlopen) -> None:
    request = urllib.request.Request(_guest_url(namespace, key), method="DELETE",
                                     headers=METADATA_HEADERS)
    try:
        with opener(request, timeout=10):
            return
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise


def guest_attribute_keys(*, namespace: str = GUEST_NAMESPACE,
                         opener: Opener = urllib.request.urlopen) -> list[str]:
    """Every key under `namespace`, as the metadata server lists them (one per line)."""

    request = urllib.request.Request(_guest_namespace_url(namespace), headers=METADATA_HEADERS)
    try:
        with opener(request, timeout=10) as response:
            return [line.strip() for line in response.read().decode("utf-8").splitlines()
                    if line.strip()]
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return []
        raise


def encode_reply(stdout: str) -> list[str]:
    """The reply's chunks: gzip + base64, cut to `REPLY_CHUNK_CHARS`; refused when too large."""

    blob = base64.b64encode(gzip.compress(stdout.encode("utf-8"), mtime=0)).decode("ascii")
    chunks = [blob[index:index + REPLY_CHUNK_CHARS]
              for index in range(0, len(blob), REPLY_CHUNK_CHARS)]
    if len(chunks) > REPLY_MAX_CHUNKS:
        raise ValueError(f"reply too large: {len(blob)} compressed characters")
    return chunks


def decode_reply(chunks: list[str]) -> str:
    return gzip.decompress(base64.b64decode("".join(chunks))).decode("utf-8")


def publish_reply(reply_id: str, status: int, stdout: str, stderr: str, *,
                  write: Callable[[str, str], None] = write_guest_attribute,
                  metadata: MetadataCalls | None = None) -> None:
    """One request's answer in guest attributes, every key one segment (`flat_key`): the chunks
    ``<id>__o__<i>``, their count ``<id>__n``, the tail of stderr ``<id>__err``, and last
    ``<id>__status``, which is what the App waits for.

    An empty stderr is not written (the reader takes a missing ``err`` as empty): Google documents
    a value's largest size and not whether an empty one is taken, and a refused write here would
    leave the App without its status."""

    # Retry only the failed PUT, with exactly the same bytes, even when the lost answer was
    # the status PUT's. No status can be published before all preceding writes succeeded.
    calls = metadata or MetadataCalls()

    def put(key: str, value: str) -> None:
        calls.send(write, key, value)

    # A reply ID that cannot be a key part is refused before anything is written.
    status_key = flat_key(reply_id, REPLY_STATUS)
    count_key, error_key = flat_key(reply_id, REPLY_COUNT), flat_key(reply_id, REPLY_ERROR)
    try:
        chunks = encode_reply(stdout)
    except ValueError as error:
        put(error_key, str(error)[:200])
        put(count_key, "0")
        put(status_key, "too_large")
        return
    for index, chunk in enumerate(chunks):
        put(flat_key(reply_id, REPLY_CHUNK, str(index)), chunk)
    put(count_key, str(len(chunks)))
    if stderr:
        put(error_key, stderr[-200:])
    put(status_key, f"done:{status}")


# --- The control queue ----------------------------------------------------------------------------


@dataclass
class ControlMessage:
    """One control event as received: its body, and the two ways the agent is done with it."""

    body: str
    message_id: str
    _settle: Callable[[], None]
    _leave: Callable[[float], None]

    def acknowledge(self) -> None:
        """SQS's DeleteMessage: the event is done and is never delivered again."""

        self._settle()

    def leave(self, visibility_timeout: float) -> None:
        """Not deleted: handed out again once `visibility_timeout` passes, or dropped."""

        self._leave(visibility_timeout)


class PubSubControlQueue:
    """A lane's control queue: SQS FIFO's ReceiveMessage and DeleteMessage, on a pull subscription.

    `receive` returns at most one message, as the AWS agent asks SQS for one. Settling is tried
    `SETTLE_ATTEMPTS` times on a failure in passing. A message left `MAX_RECEIVES` times is
    acknowledged and journaled instead of coming back a fourth time.
    """

    def __init__(self, project: str, subscription: str, credential: MetadataCredential, *,
                 opener: Opener = urllib.request.urlopen,
                 clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep,
                 report: Callable[[str], None] = report_slow) -> None:
        self._base = f"{PUBSUB}/projects/{project}/subscriptions/{subscription}"
        self._credential = credential
        self._open = opener
        self._clock = clock
        self._sleep = sleep
        self._report = report
        self._receives: dict[str, int] = {}

    def _call(self, verb: str, body: Any, *, timeout: float = 30.0) -> Any:
        return google_json("POST", f"{self._base}:{verb}", self._credential.token(), body,
                           opener=self._open, timeout=timeout)

    def _timed(self, name: str, wait_seconds: float, call: Callable[[], Any]) -> Any:
        started = self._clock()
        try:
            return call()
        finally:
            seconds = self._clock() - started
            if seconds >= wait_seconds + SLOW_CALL_SECONDS:
                self._report(f"PUBSUB_SLOW:{name}:{seconds:.3f}")

    def _settled(self, settle: Callable[[], None]) -> None:
        for attempt in range(SETTLE_ATTEMPTS):
            try:
                settle()
                return
            except (urllib.error.URLError, OSError, TimeoutError):
                if attempt == SETTLE_ATTEMPTS - 1:
                    raise
                self._sleep(SETTLE_RETRY_SECONDS * 2 ** attempt)

    def receive(self, wait_seconds: float) -> list[ControlMessage]:
        try:
            pulled = self._timed("pull", wait_seconds, lambda: self._call(
                "pull", {"maxMessages": 1, "returnImmediately": True},
                timeout=PULL_TIMEOUT_SECONDS))
        except (urllib.error.URLError, OSError, TimeoutError):
            return []  # an empty receive, as boto3 rides out a failed long poll
        received = pulled.get("receivedMessages") or []
        if not received:
            return []
        item = received[0]
        ack_id = str(item.get("ackId") or "")
        message = item.get("message") or {}
        message_id = str(message.get("messageId") or ack_id)
        data = message.get("data")
        body = base64.b64decode(data).decode("utf-8") if data else ""
        count = self._receives.get(message_id, 0) + 1
        self._receives[message_id] = count
        if len(self._receives) > 1000:
            self._receives = dict(list(self._receives.items())[-500:])

        def settle() -> None:
            self._settled(lambda: self._call("acknowledge", {"ackIds": [ack_id]}))
            self._receives.pop(message_id, None)

        def leave(visibility_timeout: float) -> None:
            if count >= MAX_RECEIVES:
                self._report(f"PUBSUB_DROPPED_AFTER_MAX_RECEIVES:{message_id}:{count}")
                settle()
                return
            deadline = int(max(0, min(ACK_DEADLINE_SECONDS, visibility_timeout)))
            self._settled(lambda: self._call(
                "modifyAckDeadline", {"ackIds": [ack_id], "ackDeadlineSeconds": deadline}))

        return [ControlMessage(body=body, message_id=message_id, _settle=settle, _leave=leave)]

    def close(self) -> None:
        return


class PumpedControlQueue:
    """`PubSubControlQueue` on a thread of its own, so the agent's loop never waits on it.

    The resident agent receives, settles and heartbeats on one loop, and its heartbeats (2 s
    apart, stale after 15 s) wait while it receives. So the queue's calls run on a pump thread: the
    agent's `receive` waits only its own wait for what the pump has handed over, and its acknowledge
    or leave is the pump's next job. The pump hands over one event and does nothing else until the
    agent decides on it, renewing the message's acknowledgment deadline meanwhile, so no message is
    redelivered under the agent's feet and no HTTP call is shared between threads.
    """

    def __init__(self, queue: Any, *, start: bool = True,
                 renewal_seconds: float = ACK_RENEWAL_SECONDS) -> None:
        self._queue = queue
        self._renewal = renewal_seconds
        self._handed: queue_module.Queue[Any] = queue_module.Queue(maxsize=1)
        self._decisions: queue_module.Queue[tuple[str, float]] = queue_module.Queue(maxsize=1)
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._pump, name="pubsub-pump", daemon=True)
        if start:
            self._thread.start()

    def _pump(self) -> None:
        while not self._stopped.is_set():
            started = time.monotonic()
            try:
                messages = self._queue.receive(PUMP_MIN_IDLE_SECONDS)
                for message in messages:
                    self._handed.put(ControlMessage(
                        body=message.body, message_id=message.message_id,
                        _settle=lambda: self._decisions.put(("acknowledge", 0.0)),
                        _leave=lambda timeout: self._decisions.put(("leave", timeout))))
                    while True:
                        try:
                            decision, timeout = self._decisions.get(timeout=self._renewal)
                        except queue_module.Empty:
                            # Still held by the agent: push the deadline out again.
                            message.leave(ACK_DEADLINE_SECONDS)
                            continue
                        break
                    if decision == "acknowledge":
                        message.acknowledge()
                    else:
                        message.leave(timeout)
            except BaseException as error:  # noqa: BLE001 - handed to the agent, which ends
                self._handed.put(error)
                return
            if not messages:
                rest = PUMP_MIN_IDLE_SECONDS - (time.monotonic() - started)
                if rest > 0:
                    self._stopped.wait(rest)

    def receive(self, wait_seconds: float) -> list[ControlMessage]:
        try:
            item = self._handed.get(timeout=wait_seconds)
        except queue_module.Empty:
            return []
        if isinstance(item, BaseException):
            raise item
        return [item]

    def close(self) -> None:
        self._stopped.set()


def pumped_control_queue(project: str, subscription: str,
                         credential: MetadataCredential) -> PumpedControlQueue:
    """The runner's control queue: `PubSubControlQueue`, pumped off the agent's loop."""

    return PumpedControlQueue(PubSubControlQueue(project, subscription, credential))


def iter_chunks(values: dict[str, str], reply_id: str) -> Iterator[str]:
    """The reply's chunks in order, from a guest-attribute listing keyed `<id>__o__<n>`."""

    count = int(values.get(flat_key(reply_id, REPLY_COUNT), "0") or 0)
    for index in range(count):
        yield values[flat_key(reply_id, REPLY_CHUNK, str(index))]
