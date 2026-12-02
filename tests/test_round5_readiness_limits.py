"""Round 5's limits before the release, held together across the runner and the server.

On 2026-12-01 an Aurora bout failed before one client opened: its new RDS Proxy's hostname had not
appeared after 300 seconds. Three limits were stacked there and none was derived from the others:
the hostname lookup's own 300 seconds, the runner's readiness barrier's 300, and the server's 720
for PREPARED. The barrier fired first, as a bare `fanin_worker_ready_timeout`.

Each limit is now derived from the one below it. The runner and the server do not import each
other, so these tests are the only thing tying the two packages' numbers together, and each failure
message says which number to change.
"""

from __future__ import annotations

from runner import connection_spike_runner as runner
from runner import round5_fanin as fanin
from server import connection_spike, round5_control
from server.connection_spike_live import SETUP_DEADLINE_SECONDS


def observer_worst_case_seconds() -> float:
    """The observer step at its slowest (`DirectObserver.open_and_preflight`): its ready limit, one
    connect attempt that started just inside that limit, then its quiesce limit."""

    return (
        fanin.OBSERVER_READY_TIMEOUT_SECONDS
        + fanin.CONNECT_TIMEOUT_SECONDS
        + fanin.OBSERVER_QUIESCE_TIMEOUT_SECONDS
    )


def test_the_hostname_wait_is_the_owners_twenty_five_minutes() -> None:
    """Ryan, 2026-12-01: "maybe go up-to 25 minutes instead of 15"."""

    assert fanin.PROXY_ENDPOINT_RESOLVE_TIMEOUT_SECONDS == 25 * 60 == 1_500


def test_the_readiness_budget_outlasts_the_observer_step_and_the_hostname_wait() -> None:
    """A `max`, not a sum: the lookup's limit is counted from the start of preparation, so the
    later of the two bounds decides."""

    longest = max(observer_worst_case_seconds(), fanin.PROXY_ENDPOINT_RESOLVE_TIMEOUT_SECONDS)
    budget = runner.FANIN_WORKER_READY_BUDGET_SECONDS
    assert budget >= longest + 30, (
        f"runner/connection_spike_runner.py FANIN_WORKER_READY_BUDGET_SECONDS ({budget:g} s) must "
        f"outlast the longer of the observer step ({observer_worst_case_seconds():g} s) and the "
        f"hostname wait ({fanin.PROXY_ENDPOINT_RESOLVE_TIMEOUT_SECONDS:g} s) by at least 30 s, or "
        "a slow step is reported as fanin_worker_ready_timeout: raise "
        "FANIN_WORKER_READY_BUDGET_SECONDS"
    )


def test_the_servers_wait_for_prepared_outlasts_the_runner_and_ends_inside_setup() -> None:
    budget = runner.FANIN_WORKER_READY_BUDGET_SECONDS
    stage = round5_control.ROUND5_COMPETITOR_STAGE_DEADLINE_SECONDS
    assert stage >= budget + 30, (
        "server/round5_control.py ROUND5_COMPETITOR_STAGE_DEADLINE_SECONDS "
        f"({stage:g} s) must outlast runner/connection_spike_runner.py "
        f"FANIN_WORKER_READY_BUDGET_SECONDS ({budget:g} s) by at least 30 s, or the server's "
        "generic timeout ends the bout before the runner's own failure reaches it: raise "
        "ROUND5_COMPETITOR_STAGE_DEADLINE_SECONDS"
    )
    assert stage <= SETUP_DEADLINE_SECONDS - 60, (
        "server/round5_control.py ROUND5_COMPETITOR_STAGE_DEADLINE_SECONDS "
        f"({stage:g} s) must end at least 60 s inside SETUP_DEADLINE_SECONDS "
        f"({SETUP_DEADLINE_SECONDS:g} s), which every Round 5 lease and credential is sized by: "
        "lower runner/round5_fanin.py PROXY_ENDPOINT_RESOLVE_TIMEOUT_SECONDS and the two limits "
        "derived from it, not the setup limit"
    )


def test_the_limits_this_chain_does_not_own_are_unchanged() -> None:
    assert round5_control.ROUND5_RESIDENT_DEADLINE_SECONDS == 720
    assert round5_control.ROUND5_ARM_STAGE_DEADLINE_SECONDS == 45
    assert SETUP_DEADLINE_SECONDS == 1_800
    assert connection_spike.SETUP_DEADLINE_SECONDS == 1_800
