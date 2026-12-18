"""Round 5 on Google Cloud, installed: both runners, their roles, and the seal.

The Google counterpart of `azure_round5_install.ensure_round5` and `azure_lifecycle._round5`, in
their order:

1. Both runners installed through their metadata and a reset, their resident agents and watchers
   started and attested (`gcp_round5_runner.configure_runners`). Each agent then waits for its
   control DSN in Secret Manager, as an AWS agent waits for its secret.
2. Each runner's sealing key (the harness's ``public_key``), over the metadata channel.
3. The Lakebase lane's roles, made with the Lakebase admin sealed to that runner's key
   (``prepare_lakebase``, exactly as on AWS).
4. The competitor's roles on the r5 cluster, made with the cluster's admin credential: Terraform's
   password secret, which the runner's stand-in hands to the harness as the JSON it reads
   (``prepare_rds_baseline``, the competitor's credential ``rds`` to the harness, port 5432 on the
   instance's private address: its observer and setup verification reach the instance itself; its
   bout clients reach the managed pool on 6432 through the runner's shim).
5. The managed pool proved OFF at rest, from the competitor's runner (the pool answers on the
   private address alone), and the bell's switch validated by AlloyDB without running it
   (``validateOnly``, FINDINGS 60).
6. The seal (`Round5GcpResources`); then each lane's control DSN goes into Secret Manager
   (`publish_resident_logins`, through `lifecycle.ensure_coordination`).
7. The r5 Lakebase endpoint at its one fixed size, read on every run (`ensure_lakebase_size`): the
   installer fixes it at its ceiling when it seals Lakebase (`fix_lakebase_size`), and an
   installation sealed before that takes it here.
8. The App's own Lakebase login on the r5 branch (`ensure_app_wake_login`), which the arm wakes
   the endpoint with before the bell (`gcp_round5_pool.LakebaseWake`).

AWS's ``reassert_rds_credentials`` has no counterpart: the pool authenticates clients against the
instance itself. Every runner request goes through instance metadata and guest attributes
(`RunnerChannel`), all of it before any bout.

`install_round5(setup, manifest, outputs, echo)` is what the GCP installer calls from its
``_rounds`` once ``round5_runner_count`` is 2 and the r5 cluster is sealed. It is idempotent: a
current seal is kept, and only its control DSNs are re-published.
"""

from __future__ import annotations

import asyncio
import base64
import gzip
import hashlib
import json
import re
import secrets
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any
from urllib.parse import unquote, urlsplit

from . import lifecycle
from .capacity import GCP_ROUND5_LAKEBASE_MIN_CU, LAKEBASE_MAX_CU
from .connection_spike import ConnectionSpikeContract
from .connection_spike_live import TRUST_BUNDLE_PATH, runner_harness_sha256
from .gcp_api import THROTTLE_WAIT_SECONDS, GcpClient, GcpError
from .gcp_identity import gcloud_token_source
from .gcp_manifest import Round5GcpResources
from .gcp_round5 import gcp_round5_config_sha256
from .gcp_round5_pool import AlloyDbPool, PoolGateSpec, PoolSetupError
from .gcp_round5_runner import (
    POOLED_PORT,
    RunnerChannel,
    RunnerInstallError,
    RunnerTarget,
    configure_runners,
    gcp_runner_sha256,
    run_runner_request,
    runner_targets,
    secret_identifier,
)
from .manifest import DemoManifest, apply_manifest_environment, save_manifest

SETUP_PROTOCOL = "connection-spike-setup-v1"
DIRECT_PORT = 5432
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


def operator_gcp_client(manifest: DemoManifest) -> GcpClient:
    """The operator's Google client for this installation's project (`gcloud auth login`), which
    the shared coordination step publishes the runners' control DSNs through, during an install
    and before `antidemo serve`. It waits a throttle out as the installer's does
    (`gcp_lifecycle.gcp_client`)."""

    gcp = manifest.gcp
    if gcp is None:
        raise RunnerInstallError("Round 5 on GCP needs the gcp section sealed first")
    return GcpClient(gcp.project_id, token_source=gcloud_token_source(account=gcp.principal),
                     throttle_waits=THROTTLE_WAIT_SECONDS,
                     report=lambda line: print(line, flush=True))


def round5_stale(manifest: DemoManifest) -> bool:
    """No Round 5 seal yet, or the runners run other files than this tree's."""

    sealed = getattr(manifest, "round5_gcp", None)
    return (sealed is None or sealed.runner_harness_sha256 != runner_harness_sha256()
            or sealed.gcp_runner_sha256 != gcp_runner_sha256())


def setup_request(channel: RunnerChannel, target: RunnerTarget,
                  payload: Mapping[str, Any]) -> dict[str, Any]:
    """One setup request to the harness, over the channel; `lifecycle._round5_setup_request`."""

    encoded = base64.b64encode(gzip.compress(json.dumps(
        payload, sort_keys=True, separators=(",", ":")).encode("utf-8"))).decode("ascii")
    status, output = run_runner_request(channel, target.vm_name, encoded=encoded)
    lines = output.splitlines()
    results = [line for line in lines if line.startswith("SETUP_RESULT:")]
    if status != 0 or len(results) != 1 or f"SETUP_SETTLED:{payload['nonce']}" not in lines:
        codes = re.findall(r"RUNNER_ERROR:([a-z_]{1,64})", output)
        raise RunnerInstallError(
            f"Round 5 runner {target.vm_name} returned no exact settled {payload['action']}"
            + (f": the runner refused with {codes[-1]}" if codes else ""))
    try:
        result = json.loads(results[0].split(":", 1)[1])
    except json.JSONDecodeError as exc:
        raise RunnerInstallError(f"Round 5 runner {target.vm_name} returned invalid JSON") from exc
    expected = {"protocol": SETUP_PROTOCOL, "action": payload["action"],
                "nonce": payload["nonce"], "status": "verified"}
    if not isinstance(result, dict) or any(result.get(key) != value
                                           for key, value in expected.items()):
        raise RunnerInstallError(
            f"Round 5 runner {target.vm_name}'s result did not match its request")
    return result


def public_key(channel: RunnerChannel, target: RunnerTarget) -> tuple[str, str]:
    result = setup_request(channel, target, {"protocol": SETUP_PROTOCOL, "action": "public_key",
                                             "nonce": secrets.token_hex(16)})
    key, digest = str(result.get("public_key") or ""), str(result.get("public_key_sha256") or "")
    try:
        actual = hashlib.sha256(base64.b64decode(key, validate=True)).hexdigest()
    except ValueError as exc:
        raise RunnerInstallError(
            f"Round 5 runner {target.vm_name}'s public key is invalid") from exc
    if actual != digest:
        raise RunnerInstallError(f"Round 5 runner {target.vm_name}'s public-key digest is invalid")
    return key, digest


def _digests(result: Mapping[str, Any], target: RunnerTarget) -> tuple[str, str]:
    client = str(result.get("credential_sha256") or "")
    observer = str(result.get("observer_credential_sha256") or "")
    if _SHA256.fullmatch(client) is None or _SHA256.fullmatch(observer) is None:
        raise RunnerInstallError(
            f"Round 5 runner {target.vm_name} returned invalid baseline credential digests")
    return client, observer


def network_sha256(outputs: Mapping[str, Any]) -> str:
    """A digest of the runners' network: their one egress address and the VMs' ids."""

    runners = outputs.get("round5_runners") or {}
    return hashlib.sha256(json.dumps({
        "egress_ip": outputs.get("round5_runner_egress_ip"),
        "runners": {key: (value or {}).get("id") for key, value in sorted(runners.items())},
    }, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def published_password(dsn: str | None, role: str) -> str | None:
    """`lifecycle._published_resident_password`, read from Secret Manager.

    The password already published for `role` is re-applied, never replaced: a running agent
    holds the DSN it read at start, and a new password would leave it refused (2026-09-27 on AWS).
    """

    if not dsn:
        return None
    parsed = urlsplit(dsn)
    if parsed.scheme not in {"postgresql", "postgres"}:
        return None
    if unquote(parsed.username or "") != role or not parsed.password:
        return None
    return unquote(parsed.password)


def _current_secret(api: GcpClient, secret_id: str) -> str | None:
    """The secret's latest version, or None while it has none (Terraform makes it empty)."""

    try:
        return api.access_secret(secret_id)
    except GcpError as error:
        # `access_secret` answers an absent `versions/latest` with its own GcpError, which run 11
        # of the first install (2026-11-10) showed carries no HTTP status: match the words too.
        if error.status in (404, 400) or "has no version" in str(error):
            return None
        raise


async def publish_resident_logins(manifest: DemoManifest, store: Any, host: str,
                                  api: GcpClient) -> None:
    """Each lane's resident login on the coordination store, and its DSN in Secret Manager.

    `lifecycle.ensure_coordination`'s AWS block, with Secret Manager for Secrets Manager: the same
    lane-scoped roles and DSNs (`lifecycle._rotate_round5_resident_login`,
    `_round5_resident_dsn`), read back by each runner's agent as its VM's identity.
    """

    sealed = manifest.require_gcp_round5_resources()
    control_secrets = {"lakebase": sealed.lakebase_control_secret,
                       "competitor": sealed.competitor_control_secret}
    digest = hashlib.sha256((manifest.installation_id or manifest.run_id).encode()).hexdigest()[:16]
    roles = {"lakebase": f"anti_demo_r5_lakebase_{digest}",
             "competitor": f"anti_demo_r5_competitor_{digest}"}
    passwords: dict[str, str] = {}
    for lane, role in roles.items():
        current = await asyncio.to_thread(_current_secret, api, control_secrets[lane])
        passwords[lane] = published_password(current, role) or secrets.token_urlsafe(48)

    async def rotate(cursor: Any) -> None:
        for lane, role in roles.items():
            await lifecycle._rotate_round5_resident_login(
                cursor, database=manifest.databricks.database, role=role,
                password=passwords[lane], lane_id=lane)
        await lifecycle._retire_round5_shared_resident_login(
            cursor, database=manifest.databricks.database, role=f"anti_demo_r5_{digest}")

    await store._run(rotate)
    for lane, role in roles.items():
        dsn = lifecycle._round5_resident_dsn(host=host, database=manifest.databricks.database,
                                             role=role, password=passwords[lane],
                                             trust_bundle_path=str(TRUST_BUNDLE_PATH))
        current = await asyncio.to_thread(_current_secret, api, control_secrets[lane])
        if current != dsn:
            await asyncio.to_thread(api.add_secret_version, control_secrets[lane], dsn)


def master_secret_id(manifest: DemoManifest, outputs: Mapping[str, Any]) -> str:
    """The Secret Manager secret holding the clusters' admin password.

    Terraform's output names it (``secrets.alloydb_password.secret_id``,
    ``<installation>-alloydb-password``); the r5 seal's ``password_secret`` is read only when the
    outputs carry none, because the installer sealed the App's secret-scope key under that name
    (2026-11-10), which Secret Manager does not know.
    """

    gcp = manifest.gcp
    sealed = (gcp.clusters.get("r5").password_secret
              if gcp is not None and gcp.clusters.get("r5") is not None else "")
    from_outputs = str(((outputs.get("secrets") or {}).get("alloydb_password") or {})
                       .get("secret_id") or "")
    secret = from_outputs or sealed
    if not secret:
        raise RunnerInstallError("Round 5 on GCP needs the clusters' password secret sealed")
    return secret


def prove_pool_off(api: GcpClient, channel: RunnerChannel, manifest: DemoManifest, *,
                   competitor_runner_vm: str, secret: str,
                   report: Callable[[str], None] = print) -> None:
    """The managed pool at the database-only start, from the competitor's runner; then the bell's
    switch, validated by AlloyDB without running it (`AlloyDbPool.validate_switch`).

    No install step used to send the switch, so a request AlloyDB refuses reached the first live
    bouts and failed every one of them (FINDINGS 60). A refusal now stops the install, with the
    API's message, before anything is sealed.
    """

    gcp = manifest.gcp
    assert gcp is not None
    r5 = gcp.clusters["r5"]
    pool = AlloyDbPool(api, region=gcp.region, cluster=r5.cluster, instance=r5.instance,
                       channel=channel, competitor_runner_vm=competitor_runner_vm,
                       gate_spec=PoolGateSpec(host=r5.private_ip, port=POOLED_PORT,
                                              dbname=manifest.databricks.database,
                                              project=gcp.project_id, secret_id=secret,
                                              username=r5.admin_login))

    async def settle() -> None:
        try:
            await pool.prove_database_only_start()
        except PoolSetupError:
            await pool.reset_baseline()
        report("Round 5: the bell's managed pool switch, validated by AlloyDB without running it")
        await pool.validate_switch()

    asyncio.run(settle())


async def seed_r5_cluster(manifest: DemoManifest, password: str) -> None:
    """The installation's database and the identical base schema on r5, as the installer seeded
    them on r2 and r3 (`gcp_lifecycle.seed`) and the lanes installer on r4 and r6.

    Run 10 of the first install (2026-11-10): the harness's `prepare_rds_baseline` connected to a
    database that did not exist on r5 ("database anti_demo does not exist"), which the sealed
    harness can only report as `baseline_role_setup_failed`.
    """

    from . import lifecycle
    from .gcp_lifecycle import _ensure_alloydb_database, alloydb_material

    await _ensure_alloydb_database(manifest, "r5", password)
    await lifecycle._apply_schema(
        alloydb_material(manifest, "r5", password, database=manifest.databricks.database))


def ensure_round5(
    manifest: DemoManifest,
    *,
    api: GcpClient,
    channel: RunnerChannel,
    outputs: Mapping[str, Any],
    admin_password: str,
    check: Callable[[], None] | None = None,
    report: Callable[[str], None] = print,
    seed: Callable[[DemoManifest, str], Any] = seed_r5_cluster,
) -> Round5GcpResources:
    """Install and set up both runners, seed r5, prove the pool off, and return the seal (not yet
    saved)."""

    gcp = manifest.gcp
    if gcp is None or "r5" not in gcp.clusters:
        raise RunnerInstallError("Round 5 on GCP needs the r5 cluster sealed first")
    r5 = gcp.clusters["r5"]
    if check:
        check()
    report("Round 5: the installation's database and base schema on the r5 cluster")
    asyncio.run(seed(manifest, admin_password))
    lakebase_target, competitor_target = runner_targets(outputs, project=gcp.project_id,
                                                        region=gcp.region)
    harness = runner_harness_sha256()
    database = manifest.databricks.database
    sealed = getattr(manifest, "round5_gcp", None)
    secret = master_secret_id(manifest, outputs)
    bucket = str((outputs.get("bucket") or {}).get("name") or gcp.bucket)
    archive_prefix = str(((outputs.get("bucket_prefixes") or {}).get("runner_archive"))
                         or "runner/archive")

    installs = configure_runners(
        api, channel, (lakebase_target, competitor_target), bucket=bucket,
        archive_prefix=archive_prefix, expected_harness_sha256=harness,
        keep_trust_bundle_sha256=sealed.trust_bundle_sha256 if sealed is not None else None,
        require_tls_hosts=(r5.private_ip,), master_secret_id=secret,
        master_login=r5.admin_login, report=report)
    trust = installs["lakebase"].trust_bundle_sha256

    report("Round 5: each runner's sealing key")
    lakebase_key, lakebase_key_sha256 = public_key(channel, lakebase_target)
    _, competitor_key_sha256 = public_key(channel, competitor_target)

    report("Round 5: the Lakebase lane's roles")
    if check:
        check()
    direct_host, pooled_host = lifecycle._enable_round5_lakebase_native_login(manifest)
    apply_manifest_environment(manifest)
    admin = asyncio.run(lifecycle._round_lakebase_provider(manifest, 5).connection_material())
    if admin.host != direct_host:
        raise RunnerInstallError("Round 5 Lakebase admin host differs from the control plane")
    common = {
        "protocol": SETUP_PROTOCOL, "bout_id": f"baseline-{manifest.run_id}",
        "port": DIRECT_PORT, "dbname": database, "username": lifecycle.ROUND5_NATIVE_ROLE,
        "trust_bundle_path": str(TRUST_BUNDLE_PATH), "trust_bundle_sha256": trust,
    }
    lakebase = setup_request(channel, lakebase_target, {
        **common, "action": "prepare_lakebase", "nonce": secrets.token_hex(16),
        "lane_id": "lakebase", "endpoint_host": pooled_host, "credential_host": direct_host,
        "sealed_admin": lifecycle._seal_round5_admin(lakebase_key, admin),
        "public_key_sha256": lakebase_key_sha256,
    })
    lakebase_client, lakebase_observer = _digests(lakebase, lakebase_target)

    report("Round 5: the competitor's roles on the r5 cluster, over its private address")
    competitor = setup_request(channel, competitor_target, {
        **common, "action": "prepare_rds_baseline", "nonce": secrets.token_hex(16),
        "lane_id": "rds", "endpoint_host": r5.private_ip, "credential_host": r5.private_ip,
        "master_secret_arn": secret_identifier(gcp.region, secret),
    })
    competitor_client, competitor_observer = _digests(competitor, competitor_target)

    report("Round 5: the managed pool proved off at rest, from the competitor's runner")
    prove_pool_off(api, channel, manifest, competitor_runner_vm=competitor_target.vm_name,
                   secret=secret, report=report)

    runners = outputs["round5_runners"]
    contract = ConnectionSpikeContract().sha256
    values: dict[str, Any] = {
        "lakebase_direct_host": direct_host,
        "lakebase_pooled_host": pooled_host,
        "cluster": r5.cluster,
        "instance": r5.instance,
        "instance_private_ip": r5.private_ip,
        "lakebase_runner_vm": lakebase_target.vm_name,
        "competitor_runner_vm": competitor_target.vm_name,
        "runner_machine_type": str(runners["runner-0"]["machine_type"]).rsplit("/", 1)[-1],
        "runner_service_account": str(runners["runner-0"]["service_account"]),
        "runner_egress_ip": str(outputs["round5_runner_egress_ip"]),
        "lakebase_control_topic": str(outputs["round5_control"]["runner-0"]["topic"]),
        "competitor_control_topic": str(outputs["round5_control"]["runner-1"]["topic"]),
        "lakebase_control_subscription": str(
            outputs["round5_control"]["runner-0"]["subscription"]),
        "competitor_control_subscription": str(
            outputs["round5_control"]["runner-1"]["subscription"]),
        "lakebase_control_secret": lakebase_target.control_secret_id,
        "competitor_control_secret": competitor_target.control_secret_id,
        "competitor_master_secret": secret,
        "network_sha256": network_sha256(outputs),
        "runner_harness_sha256": harness,
        "gcp_runner_sha256": gcp_runner_sha256(),
        "trust_bundle_sha256": trust,
        "runner_public_key_sha256": lakebase_key_sha256,
        "competitor_runner_public_key_sha256": competitor_key_sha256,
        "lakebase_credential_sha256": lakebase_client,
        "lakebase_observer_credential_sha256": lakebase_observer,
        "competitor_credential_sha256": competitor_client,
        "competitor_observer_credential_sha256": competitor_observer,
        "contract_sha256": contract,
    }
    baseline = hashlib.sha256(json.dumps(values, sort_keys=True,
                                         separators=(",", ":")).encode()).hexdigest()
    return Round5GcpResources(
        **values, baseline_sha256=baseline,
        config_sha256=gcp_round5_config_sha256(baseline, contract),
        sealed_at=datetime.now(UTC))


def plain_outputs(outputs: Mapping[str, Any]) -> dict[str, Any]:
    """Terraform's outputs as values. `terraform output -json` wraps each output in
    {"value": ..., "type": ..., "sensitive": ...}; a mapping already holding bare values (the
    tests', or one unwrapped before) passes through unchanged."""

    plain: dict[str, Any] = {}
    for name, entry in outputs.items():
        if isinstance(entry, Mapping) and "value" in entry and set(entry) <= {
                "value", "type", "sensitive"}:
            plain[name] = entry["value"]
        else:
            plain[name] = entry
    return plain


def verify_refresh_targets(
    api: GcpClient, manifest: DemoManifest, outputs: Mapping[str, Any],
) -> None:
    """An existing seal authorizes an upgrade of these two VMs, not their replacements."""

    sealed = manifest.require_gcp_round5_resources()
    gcp = manifest.gcp
    if (not gcp or api.project != gcp.project_id or network_sha256(outputs) != sealed.network_sha256
            or set(outputs.get("round5_runners") or {}) != {"runner-0", "runner-1"}
            or (outputs.get("bucket") or {}).get("name") != gcp.bucket
            or gcp.runner_service_account != sealed.runner_service_account
            or master_secret_id(manifest, outputs) != sealed.competitor_master_secret):
        raise RunnerInstallError("Runner refresh targets differ from the sealed installation")
    for target in runner_targets(outputs, project=gcp.project_id, region=gcp.region):
        lane = target.lane_id
        key = "runner-0" if lane == "lakebase" else "runner-1"
        runner = outputs["round5_runners"][key]
        control = outputs["round5_control"][key]
        if (target.zone != gcp.zone or target.vm_name != getattr(sealed, f"{lane}_runner_vm")
                or target.control_secret_id != getattr(sealed, f"{lane}_control_secret")
                or control.get("topic") != getattr(sealed, f"{lane}_control_topic")
                or control.get("subscription") != getattr(sealed, f"{lane}_control_subscription")
                or runner.get("service_account") != sealed.runner_service_account):
            raise RunnerInstallError("Runner or control channel differs from the seal")
        vm = api.get_compute_instance(target.zone, target.vm_name) or {}
        labels = vm.get("labels") or {}
        if (vm.get("name") != target.vm_name or vm.get("status") != "RUNNING"
                or not vm.get("id") or str(vm["id"]) != str(runner.get("instance_id"))
                or str(vm.get("zone", "")).rsplit("/", 1)[-1] != gcp.zone
                or labels.get("anti-demo-run-id") != manifest.run_id
                or labels.get("anti-demo-runner") != key or labels.get("anti-demo-round") != "r5"
                or labels.get("managed-by") != "terraform"
                or [a.get("email") for a in vm.get("serviceAccounts") or []]
                != [sealed.runner_service_account]):
            raise RunnerInstallError("Cannot confirm the original live runner VM; not resetting")


def install_round5(setup: Any, manifest: DemoManifest, outputs: Mapping[str, Any],
                   echo: Callable[[str], None] = print, *,
                   check: Callable[[], None] | None = None) -> DemoManifest:
    """Round 5 on GCP, as the installer's ``_rounds`` calls it once the runners exist.

    `setup` is the `GcpSetup` (its `inputs` make the operator's client, its `generation` holds the
    manifest). A current seal is kept and its control DSNs re-published; a stale one (no seal, or
    runner files that changed) installs both runners again, as `runner refresh` does on AWS.
    """

    # `Terraform.outputs()` hands over `terraform output -json`'s envelopes ({"value", "type",
    # "sensitive"}); this module and gcp_round5_runner read the values. Run 8 of the first install
    # (2026-11-10) read the envelopes as values and saw no runners where Terraform had two.
    outputs = plain_outputs(outputs)
    if not outputs.get("round5_runners"):
        raise RunnerInstallError(
            "Round 5 on GCP needs its two runner VMs: is round5_runner_count 2?")
    if round5_stale(manifest):
        from .gcp_lifecycle import gcp_client

        if manifest.round5_gcp is not None and check is None:
            raise RunnerInstallError("Runner refresh requires exclusive maintenance ownership")
        if check:
            check()
            api = gcp_client(setup.inputs, before_write=check)
            verify_refresh_targets(api, manifest, outputs)
        else:
            api = gcp_client(setup.inputs)
        gcp = manifest.gcp
        if gcp is None:
            raise RunnerInstallError("Round 5 on GCP needs the gcp section sealed first")
        channel = RunnerChannel(api, zone=gcp.zone)
        admin_password = setup.generation.admin_password.read_text(encoding="utf-8").strip()
        new_seal = ensure_round5(
            manifest, api=api, channel=channel, outputs=outputs, admin_password=admin_password,
            check=check, report=lambda line: echo(f"R5    {line}"))
        if check:
            check()
        manifest.round5_gcp = new_seal
        save_manifest(manifest, setup.generation.manifest)
        echo("SEAL  Round 5: both runners set up, the managed pool proved off")
    else:
        echo("R5    Round 5 is sealed and its runners are current")
    # Each lane's control DSN into Secret Manager (`publish_resident_logins`, through the shared
    # coordination step), as the Azure installer does after its seal.
    if check:
        check()
    lifecycle.ensure_coordination(manifest)
    if check:
        check()
    ensure_lakebase_size(manifest, echo)
    if check:
        check()
    ensure_app_wake_login(manifest, echo)
    return manifest


#: What the installer prints when it fixes the r5 Lakebase endpoint's size.
LAKEBASE_SIZE_LINE = (
    f"Round 5's Lakebase endpoint fixed at {GCP_ROUND5_LAKEBASE_MIN_CU:g} CU while awake")


def fix_lakebase_size(manifest: DemoManifest) -> None:
    """The r5 Lakebase endpoint at one size while awake: its floor set to its ceiling.

    So the compute does not resize under the ramp. The pooled endpoint answered logins with XX000
    inside a wake (bout 2, FINDINGS 54) and mid-ramp as the compute scaled from 0.5 toward 2 CU
    (bout 8, FINDINGS 69), and the sealed harness counted one such login as terminal for the bout.
    The arm's wake (`gcp_round5_pool.LakebaseWake`) takes the wake out of the bout; this takes out
    the scale-up. It does not take out XX000: an endpoint awake and fixed at 2 CU answered one
    login with it too (FINDINGS 79), so the GCP runner retries such a login
    (`runner/gcp_runner.retry_internal_error_logins`). The suspend timeout goes with the limits,
    as for every endpoint (`lifecycle._configure_lakebase`), so the endpoint still scales to zero
    after its last query.
    """

    binding = lifecycle._round_lakebase_binding(manifest, 5)
    lifecycle._configure_lakebase(
        manifest, project_id=binding.project_id, endpoint_name=binding.endpoint_name,
        max_cu=LAKEBASE_MAX_CU, min_cu=GCP_ROUND5_LAKEBASE_MIN_CU)


def ensure_lakebase_size(manifest: DemoManifest, echo: Callable[[str], None] = print) -> None:
    """`fix_lakebase_size` for an installation sealed before it, checked on every run.

    One read of the endpoint's limits. Any reading but the fixed size (Lakebase's own range, as an
    installation sealed before the fix reads, or no limits reported at all) is set again, with one
    line saying what it read; an endpoint already at the fixed size is left alone, silently.
    """

    binding = lifecycle._round_lakebase_binding(manifest, 5)
    maximum, minimum = lifecycle._endpoint_capacity(manifest.databricks.profile,
                                                    binding.endpoint_name)
    if minimum == GCP_ROUND5_LAKEBASE_MIN_CU and maximum == LAKEBASE_MAX_CU:
        return
    fix_lakebase_size(manifest)
    read = ("its limits were not reported" if minimum is None or maximum is None
            else f"it read {minimum:g} to {maximum:g} CU")
    echo(f"R5    {LAKEBASE_SIZE_LINE} ({read})")


def ensure_app_wake_login(manifest: DemoManifest, echo: Callable[[str], None] = print, *,
                          timeout: float = 600.0) -> None:
    """The App's own Lakebase login on the r5 branch, which Round 5's arm wakes the endpoint with.

    The arm connects to the r5 endpoint's direct host before the bell (`gcp_round5_pool.
    LakebaseWake`, FINDINGS 54), and Lakebase admits an OAuth identity only through a Postgres role
    made for it on the branch; the App has none there otherwise (lifecycle's
    `MEASURED_LAKEBASE_ROUNDS`). The role is `_ensure_lakebase_app_roles`', with no membership and
    no grant: ``SELECT 1`` needs neither. An existing role is validated and kept, so every run of
    the setup passes through here.
    """

    round4 = getattr(manifest, "round4", None)
    client_id = str(getattr(round4, "app_service_principal_client_id", "") or "")
    if not client_id:
        raise RunnerInstallError(
            "Round 5's arm wakes Lakebase as the App, and the App's identity is not sealed yet")
    branch = lifecycle._round_lakebase_binding(manifest, 5).endpoint_name.rsplit(
        "/endpoints/", 1)[0]
    lifecycle._ensure_lakebase_app_roles(manifest, client_id, (branch,), timeout=timeout)
    echo("R5    the App's own Lakebase login on the r5 branch, for the arm's wake")


__all__ = [
    "DIRECT_PORT",
    "LAKEBASE_SIZE_LINE",
    "SETUP_PROTOCOL",
    "ensure_app_wake_login",
    "ensure_lakebase_size",
    "ensure_round5",
    "fix_lakebase_size",
    "install_round5",
    "plain_outputs",
    "master_secret_id",
    "network_sha256",
    "operator_gcp_client",
    "prove_pool_off",
    "public_key",
    "publish_resident_logins",
    "published_password",
    "round5_stale",
    "setup_request",
]
