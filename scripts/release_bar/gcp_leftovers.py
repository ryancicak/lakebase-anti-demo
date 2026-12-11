"""The GCP edition's `leaks` step: nothing a bout makes is left standing or running.

    gcp_leftovers.py CHECKOUT [--wait SECONDS]

The AWS edition's `leftovers.py` counts per-bout AWS resources by their tags, and the Azure
edition's `azure_leftovers.py` its copies, data flow runs and PgBouncer. A GCP bout makes, or
starts:

- Rounds 2 and 3's copies: a cluster restored into `adsc-<run>-alloydb` or `adrc-<run>-alloydb`,
  and its primary `<copy>-primary`, found by the names every edition's adapters restore into
  (`server/gcp_inventory.copy_names` and `copy_instance_name`), whatever their labels say;
- Rounds 4 and 6's Serverless Spark batches (`adr4-...` and `adr6-...`), found by the run's label
  in any state but ended (`gcp_inventory.active_batches`): a batch bills until it ends;
- Round 6's Datastream stream, which a bout resumes and its park pauses: one still reading at rest
  is AWS's DMS task left running;
- Round 5's managed pool on the r5 primary, which the bell switches on and the cleanup switches
  off: on at rest is AWS's leaked Proxy. An instance reading `reconciling` has an update in flight,
  and its record shows a pool switch only once that update ends (FINDINGS 61), so an instance
  mid-update does not read clean either.

Lakebase's half of a bout (its branches) is the shared code's, cleaned by the shared cleanup on
every cloud. `azure_leftovers.py` reads none of it, and neither does this.

Nothing is changed. Google can still be finishing a delete that began before READY, so `--wait`
reads everything again every 30 s until nothing is left or the bound passes. A read Google refuses
is never taken for "nothing there": it is named, read again while the wait lasts, and fails the
check if it still fails at the end.

Uses `gcloud auth login` as the operator, and CHECKOUT's own code and manifest. Exit 0 with nothing
left, 1 with something still there when the wait ends, 2 when a read still failed then or CHECKOUT
holds no GCP installation.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _common import gcp_client, gcp_generation  # noqa: E402

#: How often `--wait` reads everything again.
POLL_SECONDS = 30.0


@dataclass(frozen=True)
class Leftovers:
    """One pass: each leftover as "kind name (state)", and each read that failed."""

    found: tuple[str, ...] = ()
    unreadable: tuple[str, ...] = ()

    @property
    def clean(self) -> bool:
        return not self.found and not self.unreadable


def _refusal(error: BaseException) -> str:
    """A failed read in the words that matter: Google's status, or the error's type. Never its
    message, which can name the project."""

    code = getattr(error, "code", None) or getattr(error, "status", None)
    return str(code) if code else type(error).__name__


def _state(resource: Mapping[str, Any]) -> str:
    return str(resource.get("state") or "state unknown")


def leftovers(api: Any, manifest: Any) -> Leftovers:
    """One read of everything a bout of this installation can leave behind. Read-only."""

    from server.gcp_datastream import STREAM_ACTIVE_STATES
    from server.gcp_inventory import (
        InventoryScope,
        active_batches,
        copy_instance_name,
        copy_names,
    )

    gcp = manifest.gcp
    found: list[str] = []
    unreadable: list[str] = []

    def read(what: str, call: Callable[[], Any]) -> Any:
        """The answer, or None with the refusal noted: a failed read never reads as absent."""

        try:
            return call()
        except Exception as error:  # noqa: BLE001 - a GcpError, or the token source's own
            unreadable.append(f"{what} ({_refusal(error)})")
            return None

    for copy in sorted(copy_names(manifest.run_id)):
        cluster = read(f"copy cluster {copy}", lambda copy=copy: api.get_cluster(gcp.region, copy))
        if cluster is None:
            continue  # gone, or unreadable and noted; a cluster that is gone took its primary
        found.append(f"copy cluster {copy} ({_state(cluster)})")
        primary = copy_instance_name(copy)
        instance = read(f"copy primary {primary}", lambda copy=copy, primary=primary:
                        api.get_instance(gcp.region, copy, primary))
        if instance is not None:
            found.append(f"copy primary {primary} ({_state(instance)})")

    if gcp.round4 is not None or gcp.round6 is not None:
        scope = InventoryScope(run_id=manifest.run_id, region=gcp.region, lanes=True)
        batches = read("Spark batches", lambda: active_batches(api, scope))
        found.extend(f"Spark batch {batch.name} (not ended)" for batch in batches or [])

    seal = gcp.round6
    if seal is not None:
        stream = read(f"Datastream stream {seal.stream}",
                      lambda: api.get_stream(gcp.region, seal.stream))
        state = str((stream or {}).get("state") or "")
        if state in STREAM_ACTIVE_STATES:
            found.append(f"Datastream stream {seal.stream} ({state})")

    round5 = getattr(manifest, "round5_gcp", None)
    if round5 is not None:
        instance = read(f"Round 5 primary {round5.instance}",
                        lambda: api.get_instance(gcp.region, round5.cluster, round5.instance))
        if instance is not None:
            pool = instance.get("connectionPoolConfig")
            if isinstance(pool, Mapping) and pool.get("enabled"):
                found.append(f"managed pool on at {round5.instance}")
            if instance.get("reconciling"):
                found.append(f"update in flight on {round5.instance} (reconciling)")
    return Leftovers(tuple(found), tuple(unreadable))


def read_until_clean(
    read: Callable[[], Leftovers],
    *,
    wait: float,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
) -> Leftovers:
    """`read()` again every POLL_SECONDS until it comes back clean or `wait` seconds pass."""

    deadline = clock() + wait
    while True:
        result = read()
        if result.clean or clock() >= deadline:
            return result
        echo(f"WAIT  {len(result.found)} left, {len(result.unreadable)} unreadable; reading "
             f"again in {POLL_SECONDS:.0f}s")
        sleep(POLL_SECONDS)


def verdict(result: Leftovers) -> tuple[int, list[str]]:
    """The exit status and the lines to print, the one-line verdict last."""

    lines = [*(f"LEFT  {item}" for item in result.found),
             *(f"UNREADABLE {item}" for item in result.unreadable)]
    if result.found:
        lines.append(f"{len(result.found)} leftover(s): {'; '.join(result.found)}")
        return 1, lines
    if result.unreadable:
        lines.append(f"no leftover seen, but {len(result.unreadable)} read(s) failed: "
                     f"{'; '.join(result.unreadable)}")
        return 2, lines
    lines.append("no leftovers")
    return 0, lines


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("checkout", type=Path)
    parser.add_argument("--wait", type=float, default=0.0, metavar="SECONDS")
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
    api = gcp_client(manifest.gcp.project_id)
    result = read_until_clean(lambda: leftovers(api, manifest), wait=args.wait)
    print(json.dumps({"run_id": manifest.run_id, "leftovers": list(result.found),
                      "unreadable": list(result.unreadable)}))
    code, lines = verdict(result)
    for line in lines:
        print(line)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
