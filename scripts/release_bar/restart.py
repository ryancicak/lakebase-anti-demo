"""Restart the app under live bouts, and require every round to heal by itself.

    restart.py EVIDENCE_DIR [--after-bell SECS] [--competitor ID] [--stop-start] [ROUND_ID ...]

Starts one bout per named round (default: Rounds 2, 3 and 5, the three holding
per-bout AWS resources mid-race, and Rounds 4 and 6), waits SECS after the last
observed lane clock (default 90), then writes READY_FOR_RESTART into EVIDENCE_DIR
and waits for the app to restart. A fast bout may have verified by then, but
`--stop-start` needs a bout still running at the interruption.
The restart is `run.sh`'s job: it redeploys the same build with `bootstrap.sh
--deploy-only`, which fails its Databricks identity check when launched from a
Python subprocess. If that deploy fails, `run.sh` writes DEPLOY_FAILED instead.

With `--stop-start` it stops and starts the app itself instead, deploying
nothing, which takes seconds where a redeploy takes minutes: soon enough to land
inside a Round 4 bout, which is over in about three, or a Round 6 bout.

`--competitor` is the competitor every bout races: aurora_serverless_v2 (the
default) or rds_postgres on AWS, azure_postgres on Azure, alloydb_postgres on GCP.

Each round is armed, and waited on until it is, before the next is: an armed card
nobody rings expires after 180 s. The Azure edition's Round 4 can take three or four
minutes to arm (its Prepare waits out a cold Data Factory run), and on 2026-10-20
the cards armed before it expired while it did. Name a slow-arming round first.

The restart has happened once the old sessions are gone (they live in the old
process). From then on the board is polled until all six rounds are READY again,
for up to 45 minutes. Round 5 is the slow one: it inherits the old bout's claim,
waits out the old coordinator lease, then waits for AWS to finish deleting.

Writes `events.jsonl` (every card change, with seconds since the restart) and
`summary.json` (each round's time back to READY). Needs `ANTI_DEMO_APP_URL` and
`ANTI_DEMO_PROFILE`. Exit 0 when every round healed, 1 when one did not in time,
2 when the test could not start or the redeploy failed.
"""

from __future__ import annotations

import argparse
import http.client
import json
import math
import os
import re
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _common import ABSENT_ROUNDS, ALL_ROUNDS, AppClient, ResponseLost, all_ready  # noqa: E402

DEFAULT_ROUNDS = (
    "make_schema_change_safely",
    "recover_deleted_order",
    "put_model_score_in_app",
    "survive_connection_spike",
    "analyze_live_orders_without_slowing_checkout",
)
ARM_TIMEOUT_SECONDS = 600
BELL_TIMEOUT_SECONDS = 600
RESTART_TIMEOUT_SECONDS = 30 * 60
HEAL_TIMEOUT_SECONDS = 45 * 60


class LaunchError(RuntimeError):
    """The driver could not confirm an action on one of its own sessions."""


def matches_card(snapshot: Any, round_id: str, competitor: str) -> bool:
    return (
        isinstance(snapshot, dict)
        and isinstance(snapshot.get("round"), dict)
        and snapshot["round"].get("id") == round_id
        and isinstance(snapshot.get("competitor"), dict)
        and snapshot["competitor"].get("id") == competitor
    )


def valid_clock_ms(value: Any) -> bool:
    return type(value) in (int, float) and 0 <= value < math.inf


def bell_elapsed_ms(
    round_id: str, snapshot: dict[str, Any], *, active_only: bool = False
) -> float | None:
    """A physical lane clock, shared with the GCP backup test. Zero is a real reading.

    RUNNING and run_started_at can both precede revalidation (2/3) or opening the
    verifier (4/6). Active lanes have a projected floor, finished lanes a stopped
    time. Both clocks can already be stopped while the session is RUNNING and
    awaiting diagnostics. They prove launch, but leave no race to interrupt.
    Round 5's bell-relative clocks live on its runtime, not its setup card.
    """
    state = snapshot.get("state")
    if (
        state not in ("running", "verified")
        or (active_only and state != "running")
        or snapshot.get("failure") is not None
        or snapshot.get("towel") is not None
    ):
        return None
    runtime = snapshot.get("round5_runtime")
    if round_id == "survive_connection_spike":
        if (
            not isinstance(runtime, dict)
            or runtime.get("state") != state
            or not isinstance(runtime.get("bell_id"), str)
            or not runtime["bell_id"].strip()
        ):
            return None
    elif runtime is not None:
        return None
    lanes = (runtime or snapshot).get("lanes")
    if not isinstance(lanes, dict):
        return None
    if any(
        not isinstance(lane, dict)
        or lane.get("state") in ("failed", "towelled")
        or lane.get("phase") in ("failed", "cancelled")
        for lane in lanes.values()
    ):
        return None
    for key in ("competitor", "lakebase"):
        lane = lanes.get(key)
        if lane is None:
            continue
        if runtime is None:
            activity = lane.get("activity")
            if isinstance(activity, dict) and activity.get("phase") in (
                "armed",
                "preflight",
                "preparing",
                "preparing_incident",
            ):
                continue
            if lane.get("state") == "verified":
                if not active_only and valid_clock_ms(lane.get("elapsed_ms")):
                    return lane["elapsed_ms"]
                continue
            if state != "running" or lane.get("state") not in ("connecting", "verifying"):
                continue
            clocks = (lane.get("elapsed_at_snapshot_ms"), lane.get("elapsed_ms"))
        else:
            phase, stop = lane.get("phase"), lane.get("bell_to_10000_observed_ms")
            if phase in ("verified", "holding") or stop is not None:
                if not active_only and valid_clock_ms(stop):
                    return stop
                continue
            if state != "running" or phase not in (
                "dispatching",
                "provisioning_proxy",
                "verifying_proxy",
                "verifying_path",
                "ramping",
            ):
                continue
            clocks = (lane.get("elapsed_at_snapshot_ms"),)
        for value in clocks:
            if valid_clock_ms(value):
                return value
    return None


def now() -> str:
    return datetime.now(UTC).isoformat()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("evidence", type=Path)
    offered = set(ALL_ROUNDS) - ABSENT_ROUNDS
    parser.add_argument("rounds", nargs="*", default=[r for r in DEFAULT_ROUNDS if r in offered])
    parser.add_argument("--after-bell", type=float, default=90.0, metavar="SECS")
    parser.add_argument("--competitor", default="aurora_serverless_v2")
    parser.add_argument("--stop-start", action="store_true")
    # Intermixed, so an option between EVIDENCE_DIR and the rounds parses: plain
    # `parse_args` refuses that order on early Python 3.12 releases (3.12.3 does).
    args = parser.parse_intermixed_args()
    evidence: Path = args.evidence
    evidence.mkdir(parents=True, exist_ok=False)
    sessions: dict[str, str] = {}
    arm_deadlines: dict[str, float] = {}
    missing: set[str] = set()

    def log(kind: str, **payload: Any) -> None:
        line = json.dumps({"at": now(), "kind": kind, **payload}, default=str)
        with (evidence / "events.jsonl").open("a", encoding="utf-8") as handle:
            handle.write(line + "\n")
        print(line[:300], flush=True)

    def get(path: str) -> tuple[int | None, Any]:
        """A GET that reports an app mid-restart as no answer instead of raising."""
        try:
            return client.call("GET", path, timeout=60)
        except (OSError, http.client.HTTPException) as error:
            log("get_error", path=path, error=f"{type(error).__name__}: {error}")
            return None, None

    def board() -> tuple[int | None, dict[str, Any]]:
        status, payload = get("/api/bout/all")
        cards = payload.get("rounds") if isinstance(payload, dict) else None
        if not isinstance(cards, dict) or not all(isinstance(c, dict) for c in cards.values()):
            return status, {}
        return status, cards

    def post(path: str, *, round_id: str | None = None, body: Any = None) -> tuple[int, Any]:
        """Replay only an unowned draft create or a control proved not to have landed."""
        try:
            return client.call("POST", path, body, timeout=600)
        except ResponseLost as lost:
            log("response_lost", path=path, detail=str(lost))
            if round_id is not None:
                snapshot = session(round_id)
                prior = {"arm": "draft", "run": "armed"}.get(path.rsplit("/", 1)[1])
                if snapshot["state"] != prior:
                    return 200, snapshot
            return client.call("POST", path, body, timeout=600)

    def session(round_id: str, control: str | None = None) -> dict[str, Any]:
        session_id = sessions[round_id]
        path = f"/api/sessions/{session_id}"
        if control:
            status, snapshot = post(f"{path}/{control}", round_id=round_id)
        else:
            status, snapshot = get(path)
        if (
            status != 200
            or not matches_card(snapshot, round_id, args.competitor)
            or snapshot.get("id") != session_id
            or not isinstance(snapshot.get("state"), str)
        ):
            raise LaunchError(f"{round_id} {control or 'read'} unconfirmed (HTTP {status})")
        return snapshot

    def checked_card(round_id: str, *, releasing: bool = False) -> dict[str, Any]:
        # Only Round 1 accepts cancel-arm during checking. Never run to release a card.
        while True:
            snapshot = session(round_id)
            if releasing and (snapshot["state"] != "checking" or round_id == "wake_idle_app"):
                return snapshot
            if time.monotonic() >= arm_deadlines[round_id]:
                raise LaunchError(f"{round_id} timed out checking the card")
            if snapshot["state"] != "checking":
                return snapshot
            time.sleep(1)

    def release() -> None:
        """Only touch sessions this run created. Finished bouts clean themselves up."""
        for round_id, session_id in sessions.items():
            if round_id in missing:
                continue
            try:
                state = checked_card(round_id, releasing=True)["state"]
                if state in ("draft", "failed", "verified", "towelled"):
                    continue
                if state not in ("checking", "armed", "running"):
                    raise LaunchError(f"unknown session state {state!r}")
                control = "towel" if state == "running" else "cancel-arm"
                result = session(round_id, control)
                if result["state"] not in ("failed", "verified", "towelled"):
                    raise LaunchError(f"{control} left the session {result['state']}")
                log("released", round=round_id, session=session_id, control=control)
            except (LaunchError, OSError, http.client.HTTPException) as error:
                log(
                    "release_failed",
                    round=round_id,
                    session=session_id,
                    error=f"{type(error).__name__}: {error}",
                )

    def arm(round_id: str) -> None:
        status, created = post(
            "/api/sessions",
            body={
                "competitor": args.competitor,
                "primary_persona": "sre",
                "corners": ["performance", "simplicity"],
                "round_id": round_id,
            },
        )
        session_id = created.get("id") if isinstance(created, dict) else None
        if (
            status != 201
            or not isinstance(session_id, str)
            or not re.fullmatch(r"[\w-]+", session_id)
            or session_id in sessions.values()
            or not matches_card(created, round_id, args.competitor)
            or created.get("state") != "draft"
        ):
            raise LaunchError(f"{round_id} create unconfirmed (HTTP {status})")
        sessions[round_id] = session_id
        arm_deadlines[round_id] = time.monotonic() + ARM_TIMEOUT_SECONDS
        snapshot = session(round_id, "arm")
        if snapshot["state"] in ("checking", "armed") and not snapshot.get("failure"):
            snapshot = checked_card(round_id)
        if snapshot["state"] != "armed" or snapshot.get("failure"):
            raise LaunchError(f"{round_id} arm: {snapshot['state']} {snapshot.get('failure')}")
        log("armed", round=round_id, session=session_id, state="armed")

    def launch() -> None:
        for round_id in args.rounds:
            arm(round_id)
        # Ring every armed card before waiting out any one round's revalidation.
        for round_id in sessions:
            snapshot = session(round_id, "run")
            log("bell", round=round_id, status=200, state=snapshot["state"])
            if snapshot["state"] not in ("running", "verified") or snapshot.get("failure"):
                raise LaunchError(f"{round_id} run: {snapshot['state']} {snapshot.get('failure')}")

        pending = list(sessions)
        deadline = time.monotonic() + BELL_TIMEOUT_SECONDS
        while pending:
            for round_id in pending.copy():
                snapshot = session(round_id)
                if time.monotonic() >= deadline:
                    raise LaunchError(f"timed out confirming bells: {pending}")
                elapsed = bell_elapsed_ms(round_id, snapshot)
                if elapsed is not None:
                    log("bell_observed", round=round_id, elapsed_ms=elapsed)
                    pending.remove(round_id)
                elif snapshot["state"] != "running" or snapshot.get("failure"):
                    raise LaunchError(f"{round_id} no physical bell: {snapshot['state']}")
            if pending:
                time.sleep(1)

        time.sleep(args.after_bell)
        running = False
        for round_id in sessions:
            snapshot = session(round_id)
            elapsed = bell_elapsed_ms(round_id, snapshot)
            if elapsed is None:
                raise LaunchError(f"{round_id} unconfirmed before restart: {snapshot['state']}")
            timed = snapshot.get("round5_runtime") or snapshot
            lanes = {k: lane.get("state", lane.get("phase")) for k, lane in timed["lanes"].items()}
            log(
                "before_restart",
                round=round_id,
                state=snapshot["state"],
                lanes=lanes,
                elapsed_ms=elapsed,
            )
            running |= bell_elapsed_ms(round_id, snapshot, active_only=True) is not None
        if args.stop_start and not running:
            raise LaunchError("no bout still running to interrupt")

    def old_sessions_gone(deadline: float) -> bool:
        # Require the App's session 404 for every old ID in the same sweep. A proxy
        # error page or a mixture of old and new processes is not a restart.
        missing.clear()
        for round_id, session_id in sessions.items():
            if time.monotonic() >= deadline:
                return False
            status, payload = get(f"/api/sessions/{session_id}")
            if status == 404 and payload == {"detail": "Session not found"}:
                missing.add(round_id)
            log(
                "old_session_after_restart",
                round=round_id,
                status=status,
                missing=round_id in missing,
            )
        return len(missing) == len(sessions) and time.monotonic() < deadline

    def observe_restart() -> int:
        deadline = time.monotonic() + RESTART_TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            if (evidence / "DEPLOY_FAILED").exists():
                log("deploy_failed")
                return 2
            if old_sessions_gone(deadline):
                break
            time.sleep(5)
        else:
            log("restart_not_observed")
            return 1
        log("restart_done", old_session_status=404)

        started = time.monotonic()
        deadline = started + HEAL_TIMEOUT_SECONDS
        last: dict[str, tuple[Any, ...]] = {}
        ready_after: dict[str, float] = {}
        while time.monotonic() < deadline:
            if (evidence / "DEPLOY_FAILED").exists():
                log("deploy_failed")
                return 2
            status, cards = board()
            after = round(time.monotonic() - started, 1)
            for round_id, card in cards.items():
                key = (status, card.get("state"), card.get("can_start"), card.get("active_phase"))
                if key != last.get(round_id):
                    log(
                        "card",
                        round=round_id,
                        after_restart_s=after,
                        http=status,
                        state=key[1],
                        can_start=key[2],
                        phase=key[3],
                        detail=str(card.get("detail") or "")[:200],
                    )
                    last[round_id] = key
                    if status == 200 and key[1] == "ready" and key[2] is True:
                        ready_after[round_id] = after
            if status == 200 and all_ready(cards) and old_sessions_gone(deadline):
                if (evidence / "DEPLOY_FAILED").exists():
                    log("deploy_failed")
                    return 2
                log("all_ready", after_restart_s=after)
                summary = {
                    "healed": True,
                    "rounds_in_play": list(sessions),
                    "ready_after_restart_s": ready_after,
                    "all_ready_after_restart_s": after,
                }
                break
            time.sleep(10)
        else:
            log("timeout")
            summary = {"healed": False, "rounds_in_play": list(sessions), "last_cards": last}
        (evidence / "summary.json").write_text(
            json.dumps(summary, indent=2, default=str), encoding="utf-8"
        )
        return 0 if summary["healed"] else 1

    if (
        not args.rounds
        or len(set(args.rounds)) != len(args.rounds)
        or set(args.rounds) - offered
        or not 0 <= args.after_bell < math.inf
    ):
        log("refused", reason="invalid or repeated rounds or invalid --after-bell")
        return 2
    client = AppClient()
    status, cards = board()
    if status != 200 or not all_ready(cards):
        log("refused", reason="not every round was READY", status=status)
        return 2

    try:
        try:
            launch()
        except (LaunchError, OSError, http.client.HTTPException) as error:
            log("launch_failed", error=f"{type(error).__name__}: {error}")
            return 2
        log("restart_begin")
        (evidence / "READY_FOR_RESTART").write_text(now(), encoding="utf-8")
        if args.stop_start:
            try:
                name = client.stop_start()
            except Exception as error:  # noqa: BLE001 - SDK failures fail the step
                log("stop_start_failed", error=f"{type(error).__name__}: {error}")
                return 2
            log("stop_start_done", app=name)
        return observe_restart()
    finally:
        if len(missing) < len(sessions):
            release()


if __name__ == "__main__":
    sys.exit(main())
