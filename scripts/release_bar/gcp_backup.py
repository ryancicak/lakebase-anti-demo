"""One round's full bout while AlloyDB backs up its source: the GCP edition's `backup` step.

    gcp_backup.py CHECKOUT ROUND OUT_DIR

The AWS edition's `backup.py` puts a source into `backing-up` with a manual snapshot, because rc10
found Rounds 2 and 3 refusing a bout over that state (2026-10-02), and the Azure edition's
`azure_backup.py` asks Azure for an on-demand backup. AlloyDB takes its automated backup in the
daily window the installer set, so a run of the bar may never meet one either; an on-demand backup
is the same thing on purpose.

An on-demand backup of a nearly empty cluster took about 35 s in Phase 0, so a bout started the
usual way could miss it. chaos.py's own `full-proof` bout runs in this process (`BackupHarness`),
and the backup is asked for at the moment that bout is armed: the fight card is made, the backup
requested (`POST .../backups?backupId=...`, sent once, under one request ID, so it is never taken
twice), and the card armed and rung straight after, as `azure_backup.py` starts its bout the moment
Azure accepts its backup. The bell is the moment that counts: the first observation of a timed
lane after source revalidation (Rounds 2 and 3) or Round 5's bell-relative clock. The answer to
`run` alone is not that observation. Everything else about the bout is the harness's:
lost answers settled from the session, the isolation poller, the cooldown, the wait for READY,
`results.json`.

The source cluster's state and the backup operation's status are read every 2 s. The step passes
only when the bout passed with no isolation failure and the backup was still in progress once the
bell had rung. A bout that passed after the backup had ended proves nothing about one, so that is
inconclusive, not a pass. Cleanup deletes only the backup whose UID Google returned for this
create, after checking its source, type and labels again. The request ID makes the name and a
label unique to this bout. The installation's run label lets ALL GONE find a backup left behind.

ROUND is Round 2 (its source is the r2 cluster), Round 3 (r3) or Round 5 (the r5 cluster, whose
primary's pool the bell switches on), as AWS backs up Round 5's sources too. Prints one summary line
last and writes OUT_DIR/backup.json. Needs ANTI_DEMO_APP_URL, ANTI_DEMO_PROFILE and `gcloud auth
login` as the operator. The App must be this installation's running snapshot, bound to its own
manifest. Exit 0 on a pass, 1 when the bout failed or the backup could not be deleted, 2 when
the target was unconfirmed, Google would not take the backup or the bell missed it.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import threading
import time
import uuid
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from functools import cache
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import chaos  # noqa: E402
from _common import gcp_client, gcp_generation  # noqa: E402
from restart import bell_elapsed_ms, matches_card, valid_clock_ms  # noqa: E402

#: Each round this step backs up, and the cluster key of its source.
ROUND_SOURCES = {
    "make_schema_change_safely": "r2",
    "recover_deleted_order": "r3",
    "survive_connection_spike": "r5",
}
COMPETITOR = "alloydb_postgres"
POLL_SECONDS = 2.0
#: How long the source may take to read READY with no update in flight before the bout starts.
SOURCE_SETTLE_WAIT_SECONDS = 600.0
#: AlloyDB runs one operation at a time on a resource and refuses another with ABORTED, "unable
#: to queue the operation" (FINDINGS 26). The card is not armed yet, so the backup is asked for
#: again this often, for this long, before the refusal stands.
QUEUE_RETRY_SECONDS = 5.0
QUEUE_BOUND_SECONDS = 120.0
#: How long the backup, and then its delete, may take.
BACKUP_SETTLE_SECONDS = 1800.0
#: The bell counts as inside the backup if a sample no later than this after it read the backup in
#: progress.
BELL_TOLERANCE_SECONDS = 5.0
IN_PROGRESS = "InProgress"
ENDED = frozenset({"Succeeded", "Failed"})
BACKUP_LABELS = {"managed-by": "release-bar", "anti-demo-purpose": "release-bar-backup"}
NONCE_LABEL = "anti-demo-backup-nonce"


class BackupRefused(LookupError):
    """Google would not take the backup: a finding, not a failed bout."""


class SourceUnsettled(LookupError):
    """The source never read READY with nothing in flight, so no bout could start at rest."""


class AppUnconfirmed(RuntimeError):
    """Nothing should be sent to an App we can't tie to this checkout."""


def log(message: str) -> None:
    print(f"{datetime.now(UTC):%H:%M:%SZ} {message}", flush=True)


def _error_of(body: Any) -> tuple[str, str]:
    """Google's error status and message from an answer's body."""

    error = body.get("error") if isinstance(body, Mapping) else None
    if not isinstance(error, Mapping):
        return "", ""
    return str(error.get("status") or error.get("code") or ""), str(error.get("message") or "")


def _identifier(value: Any) -> bool:
    return isinstance(value, str) and bool(value) and value == value.strip()


def _app_origin(url: Any) -> str:
    """Only an HTTPS DNS origin, optionally ending in one slash. Never echo the input."""

    label = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
    if (not isinstance(url, str) or not re.fullmatch(rf"https://(?:{label}\.)+[a-z]{{2,63}}/?", url)
            or len(url.removesuffix("/")) > len("https://") + 253):
        raise AppUnconfirmed("expected a plain HTTPS App origin")
    return url.removesuffix("/")


def _binding(resources: Any, scope: str, key: str) -> bool:
    """The single read-only resource installed by gcp_deploy.bind_resources."""

    return (isinstance(resources, list) and len(resources) == 1
            and isinstance(resources[0], Mapping) and resources[0].get("name") == key
            and resources[0].get("secret") == {"scope": scope, "key": key, "permission": "READ"})


def app_guard(generation: Path, manifest: Any) -> Callable[[], None]:
    """Pin the original App and its running deployment. Read metadata, never secret values."""

    from databricks.sdk import WorkspaceClient

    from server import gcp_deploy, gcp_uninstall
    from server.gcp_lifecycle import Generation

    files = Generation(generation)
    profile = manifest.databricks.profile
    origin = _app_origin(os.environ.get("ANTI_DEMO_APP_URL"))
    if not _identifier(profile) or os.environ.get("ANTI_DEMO_PROFILE") != profile:
        raise AppUnconfirmed("ANTI_DEMO_PROFILE must match the saved installation profile")
    # read_app_record also compares the client ID against both round seals.
    record = gcp_uninstall.read_app_record(manifest, files)
    if (manifest.status != "ready" or manifest.round4 is None or manifest.round6 is None
            or record.get("created") is not True or not _identifier(manifest.run_id)):
        raise AppUnconfirmed("missing confirmed app.json or the installation's App seals")
    if gcp_uninstall._generation_file(files.provision_record):
        provision = gcp_uninstall.read_provision_record(files)
        if (provision.installation_id != manifest.installation_id
                or provision.run_id != manifest.run_id
                or provision.databricks_user != manifest.databricks.user
                or (provision.databricks_profile and provision.databricks_profile != profile)
                or (provision.project_id and provision.project_id != manifest.gcp.project_id)
                or provision.principal != manifest.gcp.principal
                or provision.region != manifest.gcp.region or provision.zone != manifest.gcp.zone):
            raise AppUnconfirmed("provision.json disagrees with the installation")
    name, client_id = record["name"], record["client_id"]
    source = gcp_uninstall.app_source_path(manifest, name)
    scope = gcp_deploy.secret_scope_name(name, manifest.run_id)
    # Older deployments have no source receipt. Never ignore a conflicting one.
    gcp_deploy._saved_hashes(generation / "app-source.json", {
        "installation_id": manifest.installation_id, "run_id": manifest.run_id,
        "name": name, "client_id": client_id, "path": source,
    })
    try:
        workspace = WorkspaceClient(profile=profile)
    except Exception as error:  # SDK configuration errors can include sensitive settings.
        raise AppUnconfirmed(f"cannot open the saved profile ({type(error).__name__})") from error

    def deployment() -> str:
        if (os.environ.get("ANTI_DEMO_PROFILE") != profile
                or _app_origin(os.environ.get("ANTI_DEMO_APP_URL")) != origin):
            raise AppUnconfirmed("the App target changed during the backup test")
        try:
            app = workspace.apps.get(name)
            live = app.as_dict() if hasattr(app, "as_dict") else app
        except Exception as error:  # Do not include authentication or response bodies.
            raise AppUnconfirmed(f"cannot read the App ({type(error).__name__})") from error
        if (gcp_uninstall.app_client_id(name, live) != client_id or "error" in live
                or _app_origin(live.get("url")) != origin):
            raise AppUnconfirmed("live App URL or service principal disagrees with app.json")
        for field in ("resources", "effective_resources"):
            if field == "effective_resources" and field not in live:
                continue
            if not _binding(live.get(field), scope, gcp_deploy.MANIFEST_SECRET):
                raise AppUnconfirmed("the App is not bound to this run's manifest")
        active = live.get("active_deployment")
        if live.get("pending_deployment") is not None or not isinstance(active, Mapping):
            raise AppUnconfirmed("the App needs one active deployment and none pending")
        deployment_id = active.get("deployment_id")
        if (not _identifier(deployment_id)
                or ("last_deployment_id" in live and live["last_deployment_id"] != deployment_id)
                or active.get("mode") != "SNAPSHOT" or active.get("git_source") is not None
                or gcp_uninstall._workspace_path(active.get("source_code_path")) != source
                or gcp_uninstall._value(active.get("status"), "state") != "SUCCEEDED"
                or gcp_uninstall._value(live.get("app_status"), "state") != "RUNNING"
                or gcp_uninstall._value(live.get("compute_status"), "state") != "ACTIVE"):
            raise AppUnconfirmed("no stable running deployment of this installation's App")
        return deployment_id

    original = deployment()

    def check() -> None:
        if deployment() != original:
            raise AppUnconfirmed("the App deployment changed during the backup test")

    return check


def _cluster_state(found: Any) -> str:
    if found is None:
        return "absent"
    if (not isinstance(found, Mapping) or "error" in found or not _identifier(found.get("state"))
            or not isinstance(found.get("reconciling", False), bool)):
        raise RuntimeError("malformed source cluster read")
    return found["state"]


def _operation(response: Any, url: str | None = None) -> Mapping[str, Any]:
    """A missing `done` is normal for an operation in progress. A missing operation isn't."""

    if response.status != 200:
        raise RuntimeError(f"backup operation could not be read: HTTP {response.status}")
    body = response.body
    if (not isinstance(body, Mapping) or not _identifier(body.get("name"))
            or (url and not url.endswith(f"/{body['name']}"))
            or not isinstance(body.get("done", False), bool)
            or (not body.get("done") and ("error" in body or "response" in body))
            or ("response" in body and (not isinstance(body["response"], Mapping)
                                        or "error" in body["response"]))
            or ("error" in body and (not isinstance(body["error"], Mapping)
                                     or not body["error"] or "response" in body))):
        raise RuntimeError("malformed backup operation")
    return body


def _created_uid(body: Mapping[str, Any]) -> str:
    uid = body.get("response", {}).get("uid")
    if not _identifier(uid):
        raise RuntimeError("the create operation returned no usable backup UID")
    return uid


class Recorder(threading.Thread):
    """The source cluster's state and the backup operation's status every POLL_SECONDS."""

    def __init__(self, api: Any, region: str, cluster: str, operation_url: str) -> None:
        super().__init__(daemon=True)
        self.api = api
        self.region = region
        self.cluster = cluster
        self.operation_url = operation_url
        self.samples: list[tuple[datetime, str, str]] = []
        self.ended = threading.Event()
        self.stopped = threading.Event()
        #: Google's own error for a backup operation that ended in failure, "code: message".
        self.error: str | None = None
        self.read_error: str | None = None
        self.backup_uid: str | None = None

    def sample(self) -> None:
        at = datetime.now(UTC)
        try:
            found = self.api.get_cluster(self.region, self.cluster)
            state = _cluster_state(found)
            if found and found.get("reconciling"):
                state += " reconciling"
        except Exception as error:  # noqa: BLE001 - surfaced by cleanup on the main thread
            state = f"unreadable: {type(error).__name__}"
            self.read_error = f"{type(error).__name__}: {error}"
        operation = "ended"
        if not self.ended.is_set():
            try:
                body = _operation(self.api.request("GET", self.operation_url), self.operation_url)
                if not body.get("done"):
                    operation = IN_PROGRESS
                elif body.get("error"):
                    operation = "Failed"
                    failure = body["error"]
                    self.error = (f"{failure.get('code')}: "
                                  f"{str(failure.get('message') or '')[:200]}")
                else:
                    self.backup_uid = _created_uid(body)
                    operation = "Succeeded"
            except Exception as error:  # noqa: BLE001 - surfaced by cleanup on the main thread
                self.read_error = f"{type(error).__name__}: {error}"
                operation = "Failed"
            if operation in ENDED:
                self.ended.set()
        self.samples.append((at, state, operation))

    def run(self) -> None:
        while not self.stopped.is_set():
            self.sample()
            self.stopped.wait(POLL_SECONDS)

    def operation_at(self, moment: datetime | None) -> str | None:
        """The first fresh sample begun strictly after the event; never carry one forward."""

        if moment is None:
            return None
        for at, _, operation in self.samples:
            if 0 < (at - moment).total_seconds() <= BELL_TOLERANCE_SECONDS:
                return operation
        return None


class OnDemandBackup:
    """One on-demand backup of the round's source: asked for once, followed, then deleted."""

    def __init__(
        self,
        api: Any,
        *,
        region: str,
        cluster: str,
        backup_id: str,
        labels: Mapping[str, str],
        check_app: Callable[[], None],
        project: str | None = None,
        recorder: Callable[..., Any] = Recorder,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        from server.gcp_api import ALLOYDB

        self.api = api
        self.region = region
        self.cluster = cluster
        self.project = project or api.project
        self._project_number = cache(api.project_number)
        self.source_path = api.cluster_path(region, cluster)
        self.source_uid: str | None = None
        # The same nonce across queue retries, never across bouts in the same second.
        request = uuid.uuid4()
        self.request_id = str(request)
        self.backup_id = f"{backup_id}-{request.hex}"
        self.labels = {**labels, **BACKUP_LABELS, NONCE_LABEL: request.hex}
        self.backup_path = api.backup_path(region, self.backup_id)
        self.alloydb = ALLOYDB
        self.collection = f"{ALLOYDB}/{api.location_path(region)}/backups"
        self.url = f"{ALLOYDB}/{self.backup_path}"
        self.requested = False
        self.recorder: Any = None
        self._check_app = check_app
        self._new_recorder = recorder
        self._sleep = sleep
        self._clock = clock

    def body(self) -> dict[str, Any]:
        return {"clusterName": self.source_path, "type": "ON_DEMAND", "labels": dict(self.labels)}

    def _live_path(self, name: Any) -> Any:
        """Only Google's independently resolved project number can stand in for the ID."""

        if isinstance(name, str) and (match := re.match(r"projects/([0-9]+)/", name)):
            if match[1] == self._project_number():
                return f"projects/{self.project}/{name[match.end():]}"
        return name

    def _operation_url(self, body: Mapping[str, Any]) -> str:
        prefix = f"{self.api.location_path(self.region)}/operations/"
        name = self._live_path(body["name"])
        if not name.startswith(prefix) or not re.fullmatch(r"[\w-]+", name[len(prefix):]):
            raise RuntimeError("unverified backup operation name")
        return f"{self.alloydb}/{body['name']}"

    def verify_source(self, source: Any) -> None:
        """Pin the cluster UID while settling, then recheck it immediately before every POST."""

        labels = source.get("labels") if isinstance(source, Mapping) else None
        keys = ("anti-demo-run-id", "owner", "anti-demo-round")
        if (self.api.project != self.project or not isinstance(labels, Mapping)
                or not _identifier(self.labels.get("anti-demo-run-id"))
                or labels.get("managed-by") != "terraform" or "error" in source
                or any(labels.get(k) != self.labels[k] for k in keys if k in self.labels)
                or self._live_path(source.get("name")) != self.source_path
                or not _identifier(source.get("uid"))
                or (self.source_uid is not None and self.source_uid != source["uid"])):
            raise RuntimeError("cannot verify ownership of the source cluster; not backing it up")
        self.source_uid = source["uid"]

    def take(self) -> None:
        """Ask for the backup and start following it. Raises BackupRefused, in Google's words, when
        Google will not take one."""

        deadline = self._clock() + QUEUE_BOUND_SECONDS
        url = f"{self.collection}?backupId={self.backup_id}&requestId={self.request_id}"
        while True:
            self._check_app()
            source = self.api.get_cluster(self.region, self.cluster)
            self.verify_source(source)
            if _cluster_state(source) != "READY" or source.get("reconciling"):
                raise SourceUnsettled("the source no longer reads READY at rest")
            self.requested = True
            # Even an auth/throttle retry would bypass both of the checks above.
            accepted = self.api.request("POST", url, self.body(), idempotent=False,
                                        single_attempt=True)
            if accepted.status == 200:
                body = _operation(accepted)
                if "error" in body:
                    code, message = _error_of(body)
                    raise BackupRefused(f"Google refused the backup: {code}: {message[:200]}")
                break
            code, message = _error_of(accepted.body)
            queued = accepted.status == 409 and (code == "ABORTED"
                                                  or "unable to queue" in message.lower())
            if not queued or self._clock() >= deadline:
                raise BackupRefused(f"Google refused the backup: {code or accepted.status}: "
                                    f"{message[:200]}")
            self._sleep(QUEUE_RETRY_SECONDS)
        uid = _created_uid(body) if body.get("done") else None
        self.recorder = self._new_recorder(self.api, self.region, self.cluster,
                                           self._operation_url(body))
        if uid is not None:
            self.recorder.backup_uid = uid
            self.recorder.ended.set()
        self.recorder.start()
        log(f"backup {self.backup_id} of {self.cluster} accepted")

    def _owned_backup(self) -> Mapping[str, Any] | None:
        """404 alone proves absence. A name, even a unique one, is not authority to delete."""

        live = self.api.get_backup(self.region, self.backup_id)
        if live is None:
            return None
        uid = getattr(self.recorder, "backup_uid", None)
        if (self.api.project != self.project or not isinstance(live, Mapping) or "error" in live
                or not _identifier(uid) or live.get("uid") != uid
                or not _identifier(self.source_uid) or live.get("clusterUid") != self.source_uid
                or self._live_path(live.get("name")) != self.backup_path
                or self._live_path(live.get("clusterName")) != self.source_path
                or ("state" in live and not _identifier(live["state"]))
                or ("etag" in live and not _identifier(live["etag"]))
                or live.get("type") != "ON_DEMAND" or live.get("labels") != self.labels):
            raise SystemExit("cannot verify ownership of the backup; not deleting it")
        return live

    def delete(self) -> str:
        """Delete this request's own backup if it exists, and wait until it reads gone.

        Waits first for one still being taken, then sends the delete again while Google refuses
        it, within BACKUP_SETTLE_SECONDS. Returns what it did; SystemExit when it could not.
        """

        if not self.requested:
            return "no backup was asked for"
        recorder = self.recorder
        if recorder is None:
            return "backup creation was not confirmed; no delete attempted"
        deadline = self._clock() + BACKUP_SETTLE_SECONDS
        while recorder.is_alive() and not recorder.ended.is_set():
            if self._clock() >= deadline:
                raise SystemExit("the backup never finished; verify ownership before cleanup")
            self._sleep(POLL_SECONDS)
        if error := getattr(recorder, "read_error", None):
            raise SystemExit(f"cannot verify the backup: {error}")
        if getattr(recorder, "error", None):
            return "backup creation failed; no delete attempted"
        # A resource Google accepted moments ago can read 404 for a while, so one 404 doesn't
        # prove there is nothing to delete (azure_backup.py's rule).
        for attempt in range(4):
            live = self._owned_backup()
            if live is not None:
                break
            if attempt < 3:
                self._sleep(10)
        else:
            return "no backup to delete"
        while True:
            # Don't let a transport retry a lost DELETE against a replacement by name alone.
            etag = live.get("etag")
            url = self.url + ("?" + urlencode({"etag": etag}) if etag else "")
            response = self.api.request("DELETE", url, idempotent=False)
            if response.status == 404:
                break
            if response.status == 200:
                body = _operation(response)
                operation_url = self._operation_url(body)
                while not body.get("done"):
                    if self._clock() >= deadline:
                        raise SystemExit("the backup delete never finished; verify it by hand")
                    self._sleep(POLL_SECONDS)
                    body = _operation(self.api.request("GET", operation_url), operation_url)
                if "error" not in body:
                    break
            if response.status in (401, 403) or self._clock() >= deadline:
                raise SystemExit(f"the backup's delete was refused ({response.status}); "
                                 "delete it by hand")
            self._sleep(10)
            live = self._owned_backup()
            if live is None:
                return "backup deleted"
        while self._owned_backup() is not None:
            if self._clock() >= deadline:
                raise SystemExit("the backup still reads present; delete it by hand")
            self._sleep(10)
        return "backup deleted"


class BackupHarness(chaos.Harness):
    """chaos.py's harness, with the backup asked for at the moment its one bout is armed, and when
    the arm was sent and the bell had rung kept."""

    def __init__(self, evidence: Path, take_backup: Callable[[], None], *,
                 check_app: Callable[[], None]) -> None:
        check_app()  # the source may have taken minutes to settle
        super().__init__(evidence)
        self._check_app = check_app
        self._take_backup = take_backup
        #: Google's refusal of the backup, when it would not take one; the bout then never arms.
        self.refusal: str | None = None
        self.arm_sent_at: datetime | None = None
        self.bell_at: datetime | None = None
        self._run_session: str | None = None

    def request(self, method: str, path: str, **kwargs: Any) -> tuple[int, Any]:
        # Including the card create and any retry settled by the parent harness.
        if method == "POST":
            self._check_app()
            if path.endswith("/arm") and self.arm_sent_at is None:
                self.arm_sent_at = datetime.now(UTC)
        return super().request(method, path, **kwargs)

    def post(self, session_id: str, control: str, timeout: float = 300) -> dict[str, Any]:
        if control == "arm" and self.arm_sent_at is None:
            try:
                self._take_backup()
            except (BackupRefused, SourceUnsettled) as refusal:
                # Raised on into the harness, which fails the scenario and releases the card.
                self.refusal = str(refusal)
                raise
        answer = super().post(session_id, control, timeout)
        if control == "run":
            self._run_session = session_id
            self._observe_bell(session_id, answer)
        return answer

    def get_session(self, session_id: str) -> dict[str, Any]:
        # Use the harness's bounded verdict polls, including the read after a lost POST.
        snapshot = super().get_session(session_id)
        self._observe_bell(session_id, snapshot)
        return snapshot

    def _observe_bell(self, session_id: str, snapshot: dict[str, Any]) -> None:
        if session_id != self._run_session:
            return
        (round_id,) = chaos.ROUNDS
        if not matches_card(snapshot, round_id, COMPETITOR) or snapshot.get("id") != session_id:
            raise RuntimeError("the bell observation did not identify this bout")
        if self.bell_at is not None:
            return
        elapsed = bell_elapsed_ms(round_id, snapshot)
        if elapsed is not None:
            # Do not backdate to the server's wall clock or subtract the lane time: the
            # recorder must start a new read after we know the physical clock is running.
            self.bell_at = datetime.now(UTC)
            self.log("bell_observed", session_id=session_id, elapsed_ms=elapsed)


def source_cluster(manifest: Any, round_id: str) -> str:
    """The cluster ROUND's bout asks for its restore or its pool switch."""

    key = ROUND_SOURCES[round_id]
    if key == "r5":
        sealed = getattr(manifest, "round5_gcp", None)
        if sealed is not None:
            return str(sealed.cluster)
    seal = manifest.gcp.clusters.get(key)
    if seal is None:
        raise SystemExit(f"this installation seals no {key} cluster, so {round_id} has no source "
                         "to back up")
    return str(seal.cluster)


def backup_labels(manifest: Any) -> dict[str, str]:
    """The installation's own labels (`GcpManifest.labels`, its policy labels included), with this
    step as the backup's manager, so ALL GONE finds one a failed delete leaves behind."""

    labels = manifest.gcp.labels(manifest.run_id, manifest.owner, manifest.expires_at)
    if labels.get("anti-demo-run-id") != manifest.run_id or NONCE_LABEL in labels:
        raise SystemExit("the installation's labels cannot safely identify this backup")
    return {**labels, **BACKUP_LABELS}


def backup_id(key: str, moment: datetime) -> str:
    """The readable part of the ID, leaving room for `-` and the request's 32 hex digits."""

    return f"release-bar-{key}-{moment:%Y%m%dt%H%M%S}"


def settle_source(
    api: Any,
    region: str,
    cluster: str,
    *,
    verify: Callable[[Any], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    """Wait for the source to read READY with no update in flight, so the bout starts on a
    cluster at rest. Raises SourceUnsettled when it never does."""

    deadline = clock() + SOURCE_SETTLE_WAIT_SECONDS
    while True:
        found = api.get_cluster(region, cluster)
        if verify is not None:
            verify(found)
        state = _cluster_state(found)
        found = found or {}
        if state == "READY" and not found.get("reconciling"):
            return
        if clock() >= deadline:
            busy = " with an update in flight" if found.get("reconciling") else ""
            raise SourceUnsettled(f"the source never read READY at rest (it read {state}{busy})")
        sleep(POLL_SECONDS)


def _full_proof(row: Mapping[str, Any]) -> bool:
    """A verified session can be a stoppage: only two successful lanes prove this step."""

    terminal = row.get("terminal")
    if (row.get("passed") is not True or not isinstance(terminal, Mapping)
            or terminal.get("state") != "verified" or terminal.get("failure") is not None):
        return False
    expected = {"lakebase", "competitor"}
    lanes = terminal.get("lanes")
    if (not isinstance(lanes, Mapping) or set(lanes) != expected
            or any(not isinstance(lane, Mapping) or lane.get("state") != "verified"
                   for lane in lanes.values())):
        return False
    if row.get("round") != "survive_connection_spike":
        return row.get("round") in ("make_schema_change_safely", "recover_deleted_order")
    runtime = terminal.get("round5_runtime")
    if not isinstance(runtime, Mapping) or runtime.get("state") != "verified":
        return False
    clocks = runtime.get("lanes")
    return (isinstance(clocks, Mapping) and set(clocks) == expected
            and all(isinstance(lane, Mapping) and lane.get("phase") == "verified"
                    and valid_clock_ms(lane.get("bell_to_10000_observed_ms"))
                    for lane in clocks.values()))


def judge(
    harness: Any, recorder: Any, row: Mapping[str, Any] | None, report: dict[str, Any]
) -> tuple[list[str], list[str]]:
    """(failures, inconclusive) for one bout inside a backup, as `azure_backup.py` reads its own."""

    if harness.refusal:
        return [], [harness.refusal]
    if row is None:
        return ["the bout left no result"], []
    bout = {
        "passed": _full_proof(row),
        "started_at": row.get("started_at"),
        "arm_sent_at": harness.arm_sent_at.isoformat() if harness.arm_sent_at else None,
        "bell_at": harness.bell_at.isoformat() if harness.bell_at else None,
        "backup_at_arm": recorder.operation_at(harness.arm_sent_at) if recorder else None,
        "backup_at_bell": (
            recorder.operation_at(harness.bell_at) if recorder and harness.bell_at else None
        ),
        "isolation_failures": len(harness.isolation_failures),
        "detail": str(row.get("detail") or "")[:300],
    }
    report["bout"] = bout
    if not bout["passed"]:
        if row.get("passed") is True:
            return ["the bout failed: missing a verified result for both timed lanes"], []
        return [f"the bout failed: {bout['detail'] or 'see chaos/events.jsonl'}"], []
    if bout["isolation_failures"]:
        return [f"another round left READY during the bout ({bout['isolation_failures']} "
                "isolation failures)"], []
    if recorder is not None and recorder.error:
        return [], [f"Google accepted the backup, then failed it: {recorder.error}"]
    if harness.bell_at is None:
        return [], ["no physical bell observed; overlap is unverified"]
    if bout["backup_at_bell"] is None:
        return [], ["no fresh backup observation after the bell; overlap is unverified"]
    if bout["backup_at_bell"] != IN_PROGRESS:
        return [], ["backup ended by the first sample after the bell; overlap is unverified"]
    return [], []


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("checkout", type=Path)
    parser.add_argument("round_id", choices=sorted(ROUND_SOURCES))
    parser.add_argument("out", type=Path)
    args = parser.parse_args(argv)
    checkout, round_id, out = args.checkout.resolve(), args.round_id, args.out
    out.mkdir(parents=True, exist_ok=True)
    generation = gcp_generation(checkout)
    if generation is None:
        print(f"no GCP installation in {checkout}: it has no .anti-demo-gcp/manifest.json")
        return 2
    sys.path.insert(0, str(checkout))
    from server.manifest import load_manifest

    try:
        path = generation / "manifest.json"
        if generation.is_symlink() or path.is_symlink():
            raise AppUnconfirmed("redirected installation record")
        manifest = load_manifest(path)
        if manifest.gcp is None:
            raise AppUnconfirmed("not a GCP installation's manifest")
        check_app = app_guard(generation, manifest)
    except (OSError, RuntimeError, ValueError) as error:
        reason = str(error) if isinstance(error, AppUnconfirmed) else (
            f"cannot verify the saved App identity ({type(error).__name__})")
        (out / "backup.json").write_text(json.dumps({"round": round_id, "result": reason}),
                                         encoding="utf-8")
        print(f"REFUSED {round_id}: {reason}", flush=True)
        return 2
    api = gcp_client(manifest.gcp.project_id)
    region = manifest.gcp.region
    cluster = source_cluster(manifest, round_id)
    key = ROUND_SOURCES[round_id]
    backup = OnDemandBackup(api, project=manifest.gcp.project_id, region=region, cluster=cluster,
                            check_app=check_app,
                            backup_id=backup_id(key, datetime.now(UTC)),
                            labels={**backup_labels(manifest), "anti-demo-round": key})
    report: dict[str, Any] = {"round": round_id, "source": cluster, "backup": backup.backup_id}
    failures: list[str] = []
    inconclusive: list[str] = []
    try:
        settle_source(api, region, cluster, verify=lambda source: backup.verify_source(source))
        os.environ.update({"CHAOS_COMPETITOR": COMPETITOR, "CHAOS_QUIET": "1"})
        chaos.ROUNDS = (round_id,)
        chaos.SCENARIOS = ("full-proof",)
        harness = BackupHarness(out / "chaos", backup.take, check_app=check_app)
        harness.run()
        row = next((item for item in harness.results if item.get("round") == round_id), None)
        failures, inconclusive = judge(harness, backup.recorder, row, report)
    except SourceUnsettled as unsettled:
        inconclusive.append(str(unsettled))
    except Exception as error:  # noqa: BLE001 - cleanup still checks for an owned backup below
        failures.append(f"{type(error).__name__}: {str(error)[:200]}")
    finally:
        try:
            report["cleanup"] = backup.delete()
            log(report["cleanup"])
        except (SystemExit, Exception) as error:  # noqa: BLE001 - reported, never lost
            failures.append(f"cleanup: {error}")
        recorder = backup.recorder
        if recorder is not None:
            recorder.stopped.set()
            recorder.join(timeout=10)
            # The create may have failed while cleanup was waiting, after judge read it.
            if recorder.error and not failures and not inconclusive:
                inconclusive.append(f"Google accepted the backup, then failed it: {recorder.error}")
            report["samples"] = [(at.isoformat(), state, op) for at, state, op in recorder.samples]
            report["source_states"] = sorted({state for _, state, _ in recorder.samples})
            report["backup_states"] = sorted({op for _, _, op in recorder.samples})
    report["result"] = "; ".join(failures or inconclusive) or "passed"
    (out / "backup.json").write_text(json.dumps(report, indent=1), encoding="utf-8")
    verdict = "FAILED" if failures else "INCONCLUSIVE" if inconclusive else "PASSED"
    print(f"{verdict} {round_id} inside an on-demand backup (backup states "
          f"{report.get('backup_states')}): {report['result']}", flush=True)
    return 1 if failures else 2 if inconclusive else 0


if __name__ == "__main__":
    raise SystemExit(main())
