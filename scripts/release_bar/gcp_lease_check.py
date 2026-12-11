"""Is a GCP installation's `expires-at` lease kept alive? The GCP edition's `lease` step.

    gcp_lease_check.py CHECKOUT [--wait SECONDS] [--plan]

`lease_check.py`'s rules, read through the GCP edition's own discovery: CHECKOUT's
`server/gcp_lease.discover_gcp_lease_targets`, and whatever that module counts as a target (when
this was written, every resource carrying the run's `anti-demo-run-id` and `managed-by = terraform`
that takes a label update, of AlloyDB the clusters alone, Rounds 2 and 3's copies set aside). It
fails unless:

  * the App's `/readyz` reports `lease_state: current`, after one request to the App so that it
    has a use to renew for;
  * discovery read everything it asks (nothing `unreadable`), found something, and every target
    carries a lease;
  * the earliest lease is at least `window - 7h` away. Discovery reads the labels from Cloud Asset's
    index, which can lag a relabel by minutes, so a lease behind that floor is read again from the
    resource itself before it counts, as the keeper judges its own (`gcp_lease.renew_gcp_lease`);
  * once the installation is more than 7 h old, the lease has moved past the expiry Terraform wrote
    at install. Nothing in the release bar moves it but the App.

The keeper leaves the AlloyDB clusters alone while a bout holds the ring and comes back to them at
its next check, ten minutes later, so just after a bout the clusters can still carry the old lease
while everything else has moved. With `--wait` (default 0) every lease is read and judged again
every 30 s until the judgment passes or the bound is spent; what was still behind is printed at
the end.

With `--plan` it then runs `terraform plan` of `infra/gcp` with the generation's state and
variables, through the installer's own `gcp_lifecycle.Terraform`, as the installer plans before it
applies, and applies nothing. It fails on any proposed resource or output change, by
`lease_check.plan_drift`'s rules: infra/gcp ignores label changes on everything the App relabels
(`ignore_changes = [labels]`), so the App's relabels must be invisible to Terraform.

Needs ANTI_DEMO_APP_URL, ANTI_DEMO_PROFILE and `gcloud auth login` as the operator, and for
`--plan` the application-default credentials Terraform uses. Prints counts and times, never
identifiers. Exit 0 when every check passed, 1 when one failed, 2 when CHECKOUT holds no GCP
installation.
"""

from __future__ import annotations

import argparse
import collections
import json
import os
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _common import AppClient, gcp_client, gcp_generation  # noqa: E402
from lease_check import SLACK, _aware, plan_drift, wait_for_current_lease  # noqa: E402

#: How often `--wait` reads every lease again and judges it anew.
WAIT_POLL_SECONDS = 30.0
#: How long `terraform plan` may wait for the state's lock, and run.
PLAN_LOCK_TIMEOUT = "300s"
PLAN_TIMEOUT_SECONDS = 1800


class PlanError(RuntimeError):
    """`terraform plan` or `terraform show` stopped before there was a plan to read."""


def _refusal(error: BaseException) -> str:
    code = getattr(error, "code", None) or getattr(error, "status", None)
    return str(code) if code else type(error).__name__


def target_leases(
    api: Any, inventory: Any, floor: datetime
) -> tuple[list[tuple[str, datetime | None]], list[str], int]:
    """Each target's (asset type, lease) as the check counts it, the targets whose resource could
    not be read, and how many vanished since the search listed them.

    A lease Cloud Asset's index shows at or past `floor` stands as it is: the index lags a write,
    it never runs ahead of one. One behind the floor, or none at all, is read from the resource
    itself (`GcpClient.get_resource`), which is the lease the App last wrote.
    """

    from server.gcp_lease import parse_gcp_lease
    from server.lease import LEASE_TAG

    leases: list[tuple[str, datetime | None]] = []
    unreadable: list[str] = []
    vanished = 0
    for target in inventory.targets:
        if target.lease is not None and target.lease >= floor:
            leases.append((target.service, target.lease))
            continue
        try:
            current = api.get_resource(target.identifier)
        except Exception as error:  # noqa: BLE001 - a GcpError, an unknown service, a token
            unreadable.append(f"{target.service}: {_refusal(error)}")
            continue
        if current is None:
            vanished += 1
            continue
        labels = current.get("labels") if isinstance(current.get("labels"), Mapping) else {}
        leases.append((target.service, parse_gcp_lease(labels.get(LEASE_TAG))))
    return leases, unreadable, vanished


@dataclass(frozen=True)
class LeaseVerdict:
    """One reading of the lease: what failed, what to print about it, and the targets still
    behind the floor by asset type."""

    failures: tuple[str, ...]
    lines: tuple[str, ...]
    behind: Mapping[str, int] = field(default_factory=dict)


def judge_leases(
    api: Any,
    manifest: Any,
    *,
    now: datetime,
    discover: Callable[[Any, Any], Any] | None = None,
) -> LeaseVerdict:
    """`azure_lease_check.py`'s judgment of the lease, over the GCP edition's discovery."""

    from server import lease
    from server.gcp_lease import GcpLeaseScope, discover_gcp_lease_targets

    gcp = manifest.gcp
    # The scope the App's own keeper renews with (app.py's `_start_lease_keeper`).
    scope = GcpLeaseScope(gcp.project_id, gcp.region, gcp.zone, manifest.run_id,
                          gcp.lease_date_label)
    inventory = (discover or discover_gcp_lease_targets)(api, scope)
    window = lease.lease_window(manifest)
    sealed = _aware(manifest.expires_at)
    floor = now + window - lease.RENEW_HYSTERESIS - SLACK
    pairs, unread, vanished = target_leases(api, inventory, floor)
    leases = [moment for _, moment in pairs]
    earliest = (None if not leases or any(item is None for item in leases)
                else min(item for item in leases if item is not None))
    behind = collections.Counter(service for service, moment in pairs
                                 if moment is None or moment < floor)
    unreadable = [*inventory.unreadable, *unread]
    counts = collections.Counter(target.service for target in inventory.targets)
    distinct = collections.Counter(lease.format_lease(item) if item else "none" for item in leases)
    lines = [
        f"resources by type: {dict(sorted(counts.items()))}",
        f"unreadable: {unreadable}",
        f"vanished since the search listed them: {vanished}",
        f"window: {window}",
        f"sealed at install: {lease.format_lease(sealed)}",
        f"earliest lease: {lease.format_lease(earliest) if earliest else None}",
        f"distinct leases: {dict(distinct)}",
        f"behind the floor ({lease.format_lease(floor)}), by type: {dict(sorted(behind.items()))}",
    ]
    failures: list[str] = []
    if unreadable:
        failures.append(f"leases could not be read for: {', '.join(unreadable)}")
    if not inventory.targets:
        failures.append("no Terraform-made resources were found")
    elif not leases:
        failures.append("no target's lease could be read")
    elif earliest is None:
        failures.append("some resource carries no readable lease")
    elif earliest < floor:
        failures.append(f"the earliest lease {lease.format_lease(earliest)} is before "
                        f"{lease.format_lease(floor)}: the app is not keeping it alive")
    age = now - _aware(manifest.created_at)
    if earliest is not None and age > lease.RENEW_HYSTERESIS + SLACK:
        if earliest <= sealed:
            failures.append(f"the installation is {age} old and its lease never moved past the "
                            "expiry sealed at install")
    elif earliest is not None:
        lines.append(f"too young ({age}) for a renewal to be due; not checking that one happened")
    return LeaseVerdict(tuple(failures), tuple(lines), dict(behind))


def judge_until_passing(
    judge: Callable[[], LeaseVerdict],
    *,
    wait: float,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
) -> LeaseVerdict:
    """`judge()` again every WAIT_POLL_SECONDS until it passes or `wait` seconds pass.

    The keeper leaves the AlloyDB clusters alone while a bout holds the ring and comes back only at
    its next check, 600 s later (`gcp_lease.renew_gcp_lease`'s `hold`), so just after a bout or its
    cleanup the clusters can still carry the old lease while everything else has moved.
    """

    deadline = clock() + wait
    while True:
        verdict = judge()
        if not verdict.failures or clock() >= deadline:
            return verdict
        echo(f"WAIT  {len(verdict.failures)} lease check(s) failing, behind the floor: "
             f"{dict(verdict.behind)}; judging again in {WAIT_POLL_SECONDS:.0f}s")
        sleep(WAIT_POLL_SECONDS)


def _tail(result: subprocess.CompletedProcess[str], lines: int = 12) -> str:
    text = f"{result.stdout or ''}\n{result.stderr or ''}".strip().splitlines()
    return "\n".join(text[-lines:])


def plan_document(terraform: Any, tfvars: Path, folder: Path) -> dict[str, Any]:
    """The plan of `infra/gcp` against the generation's state, as `terraform show -json` writes
    it. The installer's `Terraform.apply` plans the same way and then applies; this stops at the
    plan, which changes nothing anywhere but the plan file in `folder`."""

    terraform.init()
    plan = folder / "lease-check.tfplan"
    planned = terraform._terraform("plan", "-input=false", "-no-color",
                                   f"-lock-timeout={PLAN_LOCK_TIMEOUT}", f"-out={plan}",
                                   f"-var-file={tfvars}", timeout=PLAN_TIMEOUT_SECONDS)
    if planned.returncode != 0:
        raise PlanError(f"terraform plan failed: {_tail(planned)}")
    shown = terraform._terraform("show", "-json", "-no-color", str(plan), timeout=600)
    if shown.returncode != 0:
        raise PlanError(f"terraform show failed: {_tail(shown)}")
    return json.loads(shown.stdout or "{}")


def plan_failures(
    generation_root: Path,
    manifest: Any,
    *,
    run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    echo: Callable[[str], None] = print,
) -> list[str]:
    """`lease_check.py --plan`'s judgment, over a plan of `infra/gcp` from the generation."""

    from server.gcp_lifecycle import GcpSetupError, Generation, Terraform, inputs_from_manifest

    generation = Generation(generation_root)
    try:
        terraform = Terraform(generation, inputs_from_manifest(manifest, generation), run=run,
                              echo=lambda _line: None)
        with tempfile.TemporaryDirectory(prefix="anti-demo-lease-plan-") as folder:
            document = plan_document(terraform, generation.tfvars, Path(folder))
    except (GcpSetupError, PlanError, OSError, ValueError) as error:
        return [f"terraform plan could not be read: {str(error)[:400]}"]
    changes, outputs, set_aside = plan_drift(document)
    echo(f"terraform plan changes set aside (foreign tags dropped, outputs reordered): {set_aside}")
    echo(f"terraform plan resource changes: {len(changes)}")
    for address, actions in changes:
        echo(f"   {'+'.join(actions or [])} {address}")
    echo(f"terraform plan output changes: {outputs}")
    if changes or outputs:
        return [f"terraform plan proposes {len(changes)} resource changes, {outputs}"]
    return []


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("checkout", type=Path)
    parser.add_argument("--wait", type=float, default=0.0, metavar="SECONDS")
    parser.add_argument("--plan", action="store_true")
    args = parser.parse_args(argv)
    checkout = args.checkout.resolve()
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

    failures: list[str] = []
    current, ready = wait_for_current_lease(AppClient())
    for key in ("lease_state", "lease_expires_at", "lease_renewed_at", "lease_window_hours"):
        print(f"readyz {key}: {ready.get(key)}")
    if not current:
        failures.append(
            f"the app's lease is {ready.get('lease_state')}: {ready.get('lease_detail')}"
        )
    api = gcp_client(manifest.gcp.project_id)
    verdict = judge_until_passing(lambda: judge_leases(api, manifest, now=datetime.now(UTC)),
                                  wait=args.wait)
    for line in verdict.lines:
        print(line)
    failures += verdict.failures
    if args.plan:
        failures += plan_failures(generation, manifest)

    for failure in failures:
        print("FAIL:", failure)
    print("LEASE OK" if not failures else "LEASE CHECK FAILED")
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
