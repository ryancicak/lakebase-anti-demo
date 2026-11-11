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
Azure accepts its backup. A GCP card has armed in a second or two in every bout driven so far, so
both the arm's check of the source and the bell fall inside the backup. The bell is the moment that
counts, as on Azure: it is when the round asks the source cluster for its restore (Rounds 2 and 3)
or its primary for the pool's switch (Round 5). Everything else about the bout is the harness's:
lost answers settled from the session, the isolation poller, the cooldown, the wait for READY,
`results.json`.

The source cluster's state and the backup operation's status are read every 2 s. The step passes
only when the bout passed with no isolation failure and the backup was still in progress once the
bell had rung. A bout that passed after the backup had ended proves nothing about one, so that is
inconclusive, not a pass. Then whatever backup of that name exists is deleted, whatever happened
before. It carries the installation's labels, run ID included, with `managed-by = release-bar`, so a
backup a failed delete leaves behind is still found by ALL GONE, which searches backups by the
run's label.

ROUND is Round 2 (its source is the r2 cluster), Round 3 (r3) or Round 5 (the r5 cluster, whose
primary's pool the bell switches on), as AWS backs up Round 5's sources too. Prints one summary line
last and writes OUT_DIR/backup.json. Needs ANTI_DEMO_APP_URL, ANTI_DEMO_PROFILE and `gcloud auth
login` as the operator. Exit 0 on a pass, 1 when the bout failed or the backup could not be
deleted, 2 when Google would not take the backup or the bell missed it.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
import uuid
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import chaos  # noqa: E402
from _common import gcp_client, gcp_generation  # noqa: E402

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


class BackupRefused(LookupError):
    """Google would not take the backup: a finding, not a failed bout."""


class SourceUnsettled(LookupError):
    """The source never read READY with nothing in flight, so no bout could start at rest."""


def log(message: str) -> None:
    print(f"{datetime.now(UTC):%H:%M:%SZ} {message}", flush=True)


def _error_of(body: Any) -> tuple[str, str]:
    """Google's error status and message from an answer's body."""

    error = body.get("error") if isinstance(body, Mapping) else None
    if not isinstance(error, Mapping):
        return "", ""
    return str(error.get("status") or error.get("code") or ""), str(error.get("message") or "")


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

    def sample(self) -> None:
        at = datetime.now(UTC)
        try:
            found = self.api.get_cluster(self.region, self.cluster) or {}
            state = str(found.get("state") or "absent") + (
                " reconciling" if found.get("reconciling") else "")
        except Exception as error:  # noqa: BLE001 - one unreadable sample is not a result
            state = f"unreadable: {type(error).__name__}"
        operation = "ended"
        if not self.ended.is_set():
            try:
                polled = self.api.request("GET", self.operation_url)
                body = polled.body if isinstance(polled.body, dict) else {}
                if polled.status != 200:
                    operation = f"HTTP {polled.status}"
                elif not body.get("done"):
                    operation = IN_PROGRESS
                elif body.get("error"):
                    operation = "Failed"
                    failure = body["error"] if isinstance(body["error"], Mapping) else {}
                    self.error = (f"{failure.get('code')}: "
                                  f"{str(failure.get('message') or '')[:200]}")
                else:
                    operation = "Succeeded"
            except Exception as error:  # noqa: BLE001
                operation = f"unreadable: {type(error).__name__}"
            if operation in ENDED:
                self.ended.set()
        self.samples.append((at, state, operation))

    def run(self) -> None:
        while not self.stopped.is_set():
            self.sample()
            self.stopped.wait(POLL_SECONDS)

    def operation_at(self, moment: datetime | None) -> str | None:
        """The backup's last status read no later than BELL_TOLERANCE_SECONDS after `moment`."""

        if moment is None:
            return None
        latest = None
        for at, _, operation in self.samples:
            if (at - moment).total_seconds() <= BELL_TOLERANCE_SECONDS:
                latest = operation
        return latest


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
        recorder: Callable[..., Any] = Recorder,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        from server.gcp_api import ALLOYDB

        self.api = api
        self.region = region
        self.cluster = cluster
        self.backup_id = backup_id
        self.labels = dict(labels)
        self.alloydb = ALLOYDB
        self.collection = f"{ALLOYDB}/{api.location_path(region)}/backups"
        self.url = f"{self.collection}/{backup_id}"
        #: One request ID for every attempt: AlloyDB ignores a create it has already acted on.
        self.request_id = str(uuid.uuid4())
        self.requested = False
        self.recorder: Any = None
        self._new_recorder = recorder
        self._sleep = sleep
        self._clock = clock

    def body(self) -> dict[str, Any]:
        return {"clusterName": self.api.cluster_path(self.region, self.cluster),
                "type": "ON_DEMAND", "labels": dict(self.labels)}

    def take(self) -> None:
        """Ask for the backup and start following it. Raises BackupRefused, in Google's words, when
        Google will not take one."""

        deadline = self._clock() + QUEUE_BOUND_SECONDS
        url = f"{self.collection}?backupId={self.backup_id}&requestId={self.request_id}"
        while True:
            self.requested = True
            accepted = self.api.request("POST", url, self.body(), idempotent=False)
            body = accepted.body if isinstance(accepted.body, dict) else {}
            if accepted.status == 200 and body.get("name"):
                break
            code, message = _error_of(accepted.body)
            queued = code == "ABORTED" or "unable to queue" in message.lower()
            if not queued or self._clock() >= deadline:
                raise BackupRefused(f"Google refused the backup: {code or accepted.status}: "
                                    f"{message[:200]}")
            self._sleep(QUEUE_RETRY_SECONDS)
        self.recorder = self._new_recorder(self.api, self.region, self.cluster,
                                           f"{self.alloydb}/{body['name']}")
        self.recorder.start()
        log(f"backup {self.backup_id} of {self.cluster} accepted")

    def delete(self) -> str:
        """Delete the backup of this name if one exists, and wait until it reads gone.

        Waits first for one still being taken, then sends the delete again while Google refuses
        it, within BACKUP_SETTLE_SECONDS. Returns what it did; SystemExit when it could not.
        """

        if not self.requested:
            return "no backup was asked for"
        deadline = self._clock() + BACKUP_SETTLE_SECONDS
        recorder = self.recorder
        while recorder is not None and recorder.is_alive() and not recorder.ended.is_set():
            if self._clock() >= deadline:
                raise SystemExit("the backup never finished; delete it by hand")
            self._sleep(POLL_SECONDS)
        # A resource Google accepted moments ago can read 404 for a while, so one 404 doesn't
        # prove there is nothing to delete (azure_backup.py's rule).
        for attempt in range(4):
            if self.api.request("GET", self.url).status != 404:
                break
            if attempt < 3:
                self._sleep(10)
        else:
            return "no backup to delete"
        while True:
            response = self.api.request("DELETE", self.url)
            if response.status == 404:
                break
            body = response.body if isinstance(response.body, dict) else {}
            if response.status == 200 and body.get("name"):
                outcome, _ = self.api.wait_operation(
                    self.alloydb, body, bound_seconds=max(deadline - self._clock(), POLL_SECONDS))
                if outcome == "Succeeded":
                    break
            if self._clock() >= deadline:
                raise SystemExit(f"the backup's delete was refused ({response.status}); "
                                 "delete it by hand")
            self._sleep(10)
        while self.api.request("GET", self.url).status != 404:
            if self._clock() >= deadline:
                raise SystemExit("the backup still reads present; delete it by hand")
            self._sleep(10)
        return "backup deleted"


class BackupHarness(chaos.Harness):
    """chaos.py's harness, with the backup asked for at the moment its one bout is armed, and when
    the arm was sent and the bell had rung kept."""

    def __init__(self, evidence: Path, take_backup: Callable[[], None]) -> None:
        super().__init__(evidence)
        self._take_backup = take_backup
        #: Google's refusal of the backup, when it would not take one; the bout then never arms.
        self.refusal: str | None = None
        self.arm_sent_at: datetime | None = None
        self.bell_at: datetime | None = None

    def post(self, session_id: str, control: str, timeout: float = 300) -> dict[str, Any]:
        if control == "arm" and self.arm_sent_at is None:
            try:
                self._take_backup()
            except BackupRefused as refusal:
                # Raised on into the harness, which fails the scenario and releases the card.
                self.refusal = str(refusal)
                raise
            self.arm_sent_at = datetime.now(UTC)
        answer = super().post(session_id, control, timeout)
        if control == "run" and self.bell_at is None:
            # Taken once the bell's answer is back: by then it has certainly rung.
            self.bell_at = datetime.now(UTC)
        return answer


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

    gcp = manifest.gcp
    return {**gcp.labels(manifest.run_id, manifest.owner, manifest.expires_at),
            "managed-by": "release-bar", "anti-demo-purpose": "release-bar-backup"}


def backup_id(key: str, moment: datetime) -> str:
    """An AlloyDB backup ID: lowercase letters, digits and hyphens, starting with a letter."""

    return f"release-bar-{key}-{moment:%Y%m%dt%H%M%S}"


def settle_source(
    api: Any,
    region: str,
    cluster: str,
    *,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    """Wait for the source to read READY with no update in flight, so the bout starts on a
    cluster at rest. Raises SourceUnsettled when it never does."""

    deadline = clock() + SOURCE_SETTLE_WAIT_SECONDS
    while True:
        found = api.get_cluster(region, cluster) or {}
        state = str(found.get("state") or "absent")
        if state == "READY" and not found.get("reconciling"):
            return
        if clock() >= deadline:
            busy = " with an update in flight" if found.get("reconciling") else ""
            raise SourceUnsettled(f"the source never read READY at rest (it read {state}{busy})")
        sleep(POLL_SECONDS)


def judge(
    harness: Any, recorder: Any, row: Mapping[str, Any] | None, report: dict[str, Any]
) -> tuple[list[str], list[str]]:
    """(failures, inconclusive) for one bout inside a backup, as `azure_backup.py` reads its own."""

    if harness.refusal:
        return [], [harness.refusal]
    if row is None:
        return ["the bout left no result"], []
    bout = {
        "passed": bool(row.get("passed")),
        "started_at": row.get("started_at"),
        "arm_sent_at": harness.arm_sent_at.isoformat() if harness.arm_sent_at else None,
        "bell_at": harness.bell_at.isoformat() if harness.bell_at else None,
        "backup_at_arm": recorder.operation_at(harness.arm_sent_at) if recorder else None,
        "backup_at_bell": recorder.operation_at(harness.bell_at) if recorder else None,
        "isolation_failures": len(harness.isolation_failures),
        "detail": str(row.get("detail") or "")[:300],
    }
    report["bout"] = bout
    if not bout["passed"]:
        return [f"the bout failed: {bout['detail'] or 'see chaos/events.jsonl'}"], []
    if bout["isolation_failures"]:
        return [f"another round left READY during the bout ({bout['isolation_failures']} "
                "isolation failures)"], []
    if recorder is not None and recorder.error:
        return [], [f"Google accepted the backup, then failed it: {recorder.error}"]
    if bout["backup_at_bell"] != IN_PROGRESS:
        return [], ["the backup had ended before the bell, so the bout did not race inside it"]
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

    manifest = load_manifest(generation / "manifest.json")
    if manifest.gcp is None:
        print("not a GCP installation's manifest")
        return 2
    api = gcp_client(manifest.gcp.project_id)
    region = manifest.gcp.region
    cluster = source_cluster(manifest, round_id)
    backup = OnDemandBackup(api, region=region, cluster=cluster,
                            backup_id=backup_id(ROUND_SOURCES[round_id], datetime.now(UTC)),
                            labels=backup_labels(manifest))
    report: dict[str, Any] = {"round": round_id, "source": cluster, "backup": backup.backup_id}
    failures: list[str] = []
    inconclusive: list[str] = []
    try:
        settle_source(api, region, cluster)
        os.environ.update({"CHAOS_COMPETITOR": COMPETITOR, "CHAOS_QUIET": "1"})
        chaos.ROUNDS = (round_id,)
        chaos.SCENARIOS = ("full-proof",)
        harness = BackupHarness(out / "chaos", backup.take)
        harness.run()
        row = next((item for item in harness.results if item.get("round") == round_id), None)
        failures, inconclusive = judge(harness, backup.recorder, row, report)
    except SourceUnsettled as unsettled:
        inconclusive.append(str(unsettled))
    except Exception as error:  # noqa: BLE001 - the backup is still deleted below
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
