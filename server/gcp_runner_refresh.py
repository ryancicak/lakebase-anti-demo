"""Exclude the *previous* App's background warmer from a GCP runner upgrade.

An idle board is not an idle request channel. The old watcher clears the last reply on
the next command, including a warm preflight from another process. Hold the same seven
leases the deployed v9 App uses, stop its compute, then own the warm slot through the
cutover. The old snapshot can boot again when compute starts to accept the deployment.
Neither the local generation lock nor the per-process metadata locks cover that interval.
"""

from __future__ import annotations

import asyncio
import json
import shutil
import threading
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

from . import gcp_deploy, gcp_round5_setup, gcp_uninstall
from .connection_spike_live import LakebaseCreationJournalStore
from .coordination import LakebaseBoutLeaseStore, LeaseHeldError, round_ring_key
from .gcp_lifecycle import GcpSetupError, Generation, _private
from .manifest import DemoManifest
from .models import BoutOperator, RoundId, SessionState
from .readiness import round_isolation_config
from .round5_warm import (
    LakebaseRound5WarmStore,
    Round5WarmState,
    WarmCoordinatorHeldError,
    WarmStoreConflictError,
)

_TTL = timedelta(seconds=120)
_HEARTBEAT = 20
_DRAIN_SECONDS = 180
_RECORD = "runner-refresh.json"


def needs_refresh(manifest: DemoManifest, generation: Generation) -> bool:
    """A reseal can precede a failed compute start, sync or deploy. Resume that cutover."""

    pending = gcp_uninstall._generation_file(generation.root / _RECORD)
    if pending and manifest.round5_gcp is None:
        raise GcpSetupError("Runner refresh record without its original Round 5 seal")
    return pending or (manifest.round5_gcp is not None and gcp_round5_setup.round5_stale(manifest))


def _app(workspace: Any, manifest: DemoManifest, name: str, client_id: str) -> dict[str, Any]:
    live = workspace.apps.get(name).as_dict()
    if gcp_uninstall.app_client_id(name, live) != client_id:
        raise GcpSetupError("App identity changed during runner refresh")
    active = live.get("active_deployment")
    if live.get("pending_deployment") or (active and (
            active.get("mode") != "SNAPSHOT" or not active.get("deployment_id")
            or gcp_uninstall._workspace_path(active.get("source_code_path"))
            != gcp_uninstall.app_source_path(manifest, name))):
        raise GcpSetupError("Runner refresh requires a stable App with its own snapshot")
    return live


def _compute(app: Mapping[str, Any]) -> str:
    return (app.get("compute_status") or {}).get("state", "")


def _deployment(app: Mapping[str, Any]) -> str | None:
    return (app.get("active_deployment") or {}).get("deployment_id")


def _set_compute(workspace: Any, name: str, get: Callable[[], dict[str, Any]],
                 desired: str, check: Callable[[], None]) -> None:
    state = _compute(get())
    if state == desired:
        return
    if state not in ("STOPPED", "ACTIVE"):
        raise GcpSetupError(f"App compute is {state or 'unknown'}; wait for it to settle and retry")
    operation = workspace.apps.start if desired == "ACTIVE" else workspace.apps.stop
    print(f"R5    waiting for App compute {desired}", flush=True)
    check()
    try:
        operation(name).result(timeout=timedelta(minutes=20))
    except Exception:
        # A lost acknowledgement isn't grounds to send a second start or stop.
        if _compute(get()) != desired:
            raise
    check()
    if _compute(get()) != desired:
        raise GcpSetupError(f"App compute did not reach {desired}; not continuing runner refresh")


class _RefreshFence:
    """The installer owns every round or none. Use the sealed DB, never an env override."""

    def __init__(self, manifest: DemoManifest, workspace: Any) -> None:
        isolated, installation_id = round_isolation_config(manifest)
        db = manifest.databricks
        coord = manifest.coordination_lakebase
        if (not isolated or not coord or not db.user
                or coord.endpoint_name != db.coordination_endpoint_name
                or coord.endpoint_name == db.endpoint_name):
            raise GcpSetupError("Runner refresh needs the sealed installation coordination DB")
        self.installation_id = installation_id
        self.epoch = f"runner-refresh-{uuid4().hex}"
        self.operator = BoutOperator(display_name="Runner maintenance", subject=self.epoch)
        self.primary = LakebaseBoutLeaseStore(
            endpoint_name=coord.endpoint_name, database=db.database, profile=db.profile,
            user=db.user, workspace_client=workspace,
            ring_key=round_ring_key(installation_id, RoundId.SURVIVE_CONNECTION_SPIKE.value,
                                   cleanup=True))
        self.warm = LakebaseRound5WarmStore(self.primary._run, database=db.database)
        self.journal = LakebaseCreationJournalStore(
            self.primary._run, authority_ring_key=self.primary.ring_key)
        self.held: list[tuple[Any, Any]] = []
        self.slot = None
        self.lost = threading.Event()
        self.deadline = 0.0

    def check(self) -> None:
        if self.lost.is_set() or time.monotonic() >= self.deadline:
            self.lost.set()
            raise GcpSetupError("Runner maintenance fence expired or was lost; retry setup")

    async def idle(self) -> bool:
        """Return whether a warm slot exists, rejecting even an expired uncleaned claim."""

        slot = await self.warm.read(self.installation_id)
        if slot is not None and (slot.claim is not None or slot.state not in (
                Round5WarmState.WARMING, Round5WarmState.READY, Round5WarmState.BLOCKED)):
            raise GcpSetupError("Runner refresh refused: Round 5 still has a claim")
        if await self.journal.unresolved_bout_ids():
            raise GcpSetupError("Runner refresh refused: Round 5 cleanup is outstanding")
        return slot is not None

    async def claim(self) -> None:
        await self.primary.initialize()
        await self.warm.initialize()
        await self.idle()
        stores = [self.primary.for_ring_key(round_ring_key(self.installation_id, r.value))
                  for r in RoundId]
        self.deadline = time.monotonic() + _TTL.total_seconds()
        for store in [*stores, self.primary]:
            if store is not self.primary:
                await store.initialize()
            try:
                lease = await store.claim(
                    session_id=self.epoch, operator=self.operator,
                    phase="maintenance_runner_refresh",
                    session_state=SessionState.RUNNING, round_id="maintenance_runner_refresh",
                    round_title="Runner maintenance", competitor_id="all",
                    competitor_name="Round 5 runners", ttl=_TTL)
            except LeaseHeldError as error:
                raise GcpSetupError(
                    "Runner refresh refused: a round or its cleanup is active") from error
            self.held.append((store, lease))
        await self.idle()
        self.check()

    async def own_warmer(self, *, has_snapshot: bool) -> None:
        """Wait for the old process's bounded coordinator lease; never steal it."""

        until = time.monotonic() + _DRAIN_SECONDS
        while True:
            self.check()
            if not await self.idle():
                if not has_snapshot:
                    return  # A seal written before the very first App deployment.
                raise GcpSetupError("Cannot verify the existing App's warm coordinator")
            try:
                self.slot = await self.warm.acquire_coordinator(
                    installation_id=self.installation_id, process_epoch=self.epoch,
                    broker_epoch=self.epoch, now=datetime.now(UTC), ttl=_TTL)
                await self.idle()
                self.check()
                return
            except (WarmCoordinatorHeldError, WarmStoreConflictError) as error:
                if time.monotonic() >= until:
                    raise GcpSetupError("Another process is still warming Round 5") from error
                await asyncio.sleep(5)

    async def heartbeat(self) -> None:
        try:
            while True:
                await asyncio.sleep(_HEARTBEAT)
                self.check()
                started = time.monotonic()
                if self.slot is not None:
                    self.slot = await self.warm.heartbeat_coordinator(
                        self.slot, now=datetime.now(UTC), ttl=_TTL)
                for store, lease in self.held:
                    await store.renew(lease, ttl=_TTL)
                self.check()
                self.deadline = started + _TTL.total_seconds()
        except BaseException:
            self.lost.set()
            raise

    async def release(self) -> None:
        # Warm ownership expires naturally, just as on an App restart. Only release
        # leases we actually claimed; the replacement will check them before startup.
        for store, lease in reversed(self.held):
            try:
                await store.release(lease)
            except Exception:
                print("WARN  a maintenance lease must expire on its bounded TTL", flush=True)
            finally:
                if store is not self.primary:
                    await store.close()
        await self.primary.close()

    async def worker(self, operation: Callable[[], Any]) -> Any:
        # Cancellation cannot stop an in-flight provider call in a thread. Drain it
        # before releasing any ring; forbid all subsequent writes, including reseal.
        self.check()
        task = asyncio.create_task(asyncio.to_thread(operation))
        try:
            value = await asyncio.shield(task)
        except asyncio.CancelledError:
            self.lost.set()
            await asyncio.gather(task, return_exceptions=True)
            raise
        self.check()
        return value


async def _cutover(
    fence: _RefreshFence, workspace: Any, manifest: DemoManifest, generation: Generation,
    name: str, client_id: str, install: Callable[[Callable[[], None]], DemoManifest],
    deploy: Callable[[DemoManifest, Callable[[], None]], str],
) -> tuple[DemoManifest, str]:
    record = generation.root / _RECORD
    identity = dict(installation_id=manifest.installation_id, run_id=manifest.run_id,
                    name=name, client_id=client_id)
    pending = gcp_uninstall._generation_file(record)
    if pending and json.loads(record.read_text(encoding="utf-8"),
                              object_pairs_hook=gcp_uninstall._unique_object) != identity:
        raise GcpSetupError("Runner refresh record names another installation")

    def live() -> dict[str, Any]:
        return _app(workspace, manifest, name, client_id)

    def power(desired: str) -> None:
        _set_compute(workspace, name, live, desired, fence.check)

    heartbeat = None
    try:
        await fence.claim()
        heartbeat = asyncio.create_task(fence.heartbeat())
        original = await fence.worker(live)
        if not pending:
            gcp_uninstall._generation_file(record.with_suffix(".json.tmp"))
            _private(record, json.dumps(identity) + "\n")
        # Even if the seal is already current, an interrupted cutover can be running
        # the old snapshot. Exclude it on every retry, without resetting current VMs.
        try:
            await fence.worker(lambda: power("STOPPED"))
            await fence.own_warmer(has_snapshot=bool(original.get("active_deployment")))
            stopped = await fence.worker(live)
            if _compute(stopped) != "STOPPED" or _deployment(stopped) != _deployment(original):
                raise GcpSetupError("App changed before runner refresh")
        except Exception:
            # No runner mutation was attempted in this window. Do not restart
            # a stale App on top of a *previously* interrupted installation.
            if not pending and _compute(original) == "ACTIVE":
                await fence.worker(lambda: power("ACTIVE"))
                record.unlink()
            raise
        # After the first possible VM write, leave a failed upgrade resumable. Never
        # restore the old seal: either runner may already be executing the new bytes.
        updated = await fence.worker(lambda: install(fence.check))
        if gcp_round5_setup.round5_stale(updated):
            raise GcpSetupError("Runner refresh did not establish the expected seal")
        # Databricks rejects deployments on stopped compute. Start while the original
        # snapshot's resource bindings still exist. Only then bind the new manifest.
        await fence.worker(lambda: power("ACTIVE"))
        try:
            url = await fence.worker(lambda: deploy(updated, fence.check))
        except Exception:
            # Never leave the old warmer running with changed runners. A deployment
            # accepted despite a lost response, or a changed identity, must not be stopped.
            current = await fence.worker(live)
            if _deployment(current) == _deployment(original):
                await fence.worker(lambda: power("STOPPED"))
            raise
        # Deployment acceptance does not prove the new warm coordinator can start.
        # The caller must verify readiness *after* release before clearing the intent.
        return updated, url
    finally:
        if heartbeat is not None:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)
        await fence.release()


def confirm_ready(generation: Generation, url: str, profile: str) -> None:
    from .gcp_lifecycle import verify_readyz

    # A timeout, interrupted check or negative read must not allow a retry down
    # the weaker same-build path simply because the VM digests already match.
    ready = verify_readyz(url, profile, require_runners=True)
    if ready.get("round5_ring_ready") is not True:
        raise GcpSetupError("The upgraded runners are not ready; refresh still pending")
    (generation.root / _RECORD).unlink()


def refresh_and_deploy(
    workspace: Any, manifest: DemoManifest, generation: Generation, name: str, client_id: str,
    install: Callable[[Callable[[], None]], DemoManifest],
) -> tuple[DemoManifest, str]:
    record = gcp_uninstall.read_app_record(manifest, generation)
    if record.get("name") != name or record.get("client_id") != client_id:
        raise GcpSetupError("The App and the runner refresh record disagree")
    revision = gcp_deploy.build_stamp()
    gcp_deploy.build_frontend()
    staged = gcp_deploy.stage_source()
    try:
        gcp_deploy.check_revision(revision)

        def deploy(updated: DemoManifest, check: Callable[[], None]) -> str:
            return gcp_deploy.deploy(
                workspace, profile=updated.databricks.profile, app_name=name, manifest=updated,
                principal=updated.databricks.user, staged=staged, generation=generation,
                staged_revision=revision, client_id=client_id, check=check)

        return asyncio.run(_cutover(_RefreshFence(manifest, workspace), workspace, manifest,
                                    generation, name, client_id, install, deploy))
    finally:
        shutil.rmtree(staged.parent, ignore_errors=True)
