"""Round 5's runners on Google Cloud: the harness installed through metadata and a reset, driven
through metadata and guest attributes, as SSM installs and drives it on AWS and Run Command on
Azure.

Google has no SSM or Run Command, so the Run Command stand-in proven in Phase 0 (FINDINGS 17) is
used throughout:

- **Install.** The installer uploads the runner archive to the installation's bucket, writes the
  VM's metadata (the archive's object and digest, the lane, its queue and secret, both systemd unit
  files, an install nonce) and the startup script, and resets the VM. The startup script runs at
  boot: it pulls the archive as the VM's own account, verifies its digest, unpacks it, builds the
  venv, installs the trust bundle, writes and starts the two units (the resident agent and the
  watcher), waits for both attestations, and publishes everything it proved into guest attributes
  under ``anti-demo/install-<nonce>__…``. The installer reads that answer and checks every digest,
  as Azure's install checks Run Command's output.
- **Requests.** The App writes a request into the VM's metadata (``anti-demo-request``); the
  resident watcher (`runner/gcp_runner.py --watch`) runs it and answers in guest attributes
  (``anti-demo/<id>__…``), which the App reads through the Compute API (`RunnerChannel`). A request
  is one harness call (SSM's ``RUNNER_PATH <request>``), the pooled-path gate (the pool answers on
  the private address only), or a ping. No SSH, no key, no inbound port.
- **Keys.** A guest attribute is exactly ``NAMESPACE/KEY``, each of letters, numerals, ``_`` and
  ``-``, the key at most 128 bytes (Compute Engine, "Set and query guest attributes"); a key with
  a slash is refused with 400 (run 9, 2026-11-10). Every key on both ends is one segment, parts
  joined with ``__`` (`flat_key`, runner/gcp_io.py's): ``watcher__ready``, ``watcher__gcp``,
  ``<id>__status``, ``<id>__n``, ``<id>__o__<i>``, ``<id>__err``.

**What is installed:** AWS's sealed harness byte for byte (`RUNNER_ASSETS`, its wrapper too, which
the harness digests though the unit runs the Google one) and the Google entry point, its I/O,
wrapper and requirements (`GCP_RUNNER_ASSETS`, digested the same way). The trust bundle is the VM's
own CA bundle: Lakebase's certificate chains to a public root, and AlloyDB's is verified by nothing
(`sslmode=require`, design decision 3), so no root is shipped for it.
"""

from __future__ import annotations

import base64
import gzip
import hashlib
import io
import json
import logging
import re
import secrets
import tarfile
import threading
import time
import urllib.parse
import zlib
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import CancelledError, ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .connection_spike_live import (
    RUNNER_ASSETS,
    RUNNER_PATH,
    TRUST_BUNDLE_PATH,
    runner_asset_sha256s,
)
from .gcp_api import COMPUTE, STORAGE, GcpClient, GcpError

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RUNNER_ROOT = PROJECT_ROOT / "runner"
INSTALL_ROOT = str(Path(RUNNER_PATH).parent)
GCP_RUNNER_PATH = f"{INSTALL_ROOT}/run_connection_spike_gcp.sh"
#: The Google half of the runner (runner/gcp_runner.py's own list, which its attestation digests).
GCP_RUNNER_ASSETS = (
    "gcp_runner.py",
    "gcp_io.py",
    "run_connection_spike_gcp.sh",
    "requirements-round5-gcp.txt",
)
#: Ubuntu's CA bundle, the runner image's (infra/gcp/round5_runners.tf: Ubuntu 24.04 LTS).
SYSTEM_CA_BUNDLE = "/etc/ssl/certs/ca-certificates.crt"
INSTALL_LOG = "/var/log/lakebase-anti-demo-round5-install.log"
JOB_ROOT = "/var/lib/lakebase-anti-demo/round5-jobs"
POOLED_PORT = 6432
#: The guest-attribute namespace and the metadata keys the runner side reads (runner/gcp_io.py).
GUEST_NAMESPACE = "anti-demo"
REQUEST_KEY = "anti-demo-request"
#: runner/gcp_io.py's guest-attribute grammar and its one-segment keys, which the watcher writes
#: and this side reads: Compute Engine's letters, numerals, underscores and hyphens, a key of at
#: most 128 bytes; parts of letters, numerals and hyphens joined by `__`. Mirrored, as SECRET_ID
#: is (the server imports nothing from runner/); tests/test_gcp_round5_runner.py pins the two.
GUEST_KEY = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
GUEST_KEY_PART = re.compile(r"^[A-Za-z0-9-]+$")
GUEST_KEY_SEPARATOR = "__"


def flat_key(*parts: str) -> str:
    """One guest-attribute key made of `parts`, as a single segment (runner/gcp_io.py's)."""

    if not parts or any(not isinstance(part, str) or GUEST_KEY_PART.fullmatch(part) is None
                        for part in parts):
        raise ValueError(f"not guest-attribute key parts: {parts!r:.160}")
    key = GUEST_KEY_SEPARATOR.join(parts)
    if GUEST_KEY.fullmatch(key) is None:
        raise ValueError(f"guest-attribute key over 128 bytes: {key[:160]!r}")
    return key


#: The watcher's attestation: its boot and pid, and the digest of the Google files it loaded.
WATCHER_READY_KEY = flat_key("watcher", "ready")
WATCHER_GCP_KEY = flat_key("watcher", "gcp")
# One small, ID-bound value per probe, mirrored in runner/gcp_io.py.
GATE_REPLY_KEY = flat_key("gate", "reply")
#: A reply's fields, each `flat_key(<request id>, field)`; the status is written last.
REPLY_CHUNK, REPLY_COUNT, REPLY_ERROR, REPLY_STATUS = "o", "n", "err", "status"
METADATA_KEYS = {
    "nonce": "anti-demo-install-nonce",
    "object": "anti-demo-archive-object",
    "sha256": "anti-demo-archive-sha256",
    "bucket": "anti-demo-bucket",
    "lane": "anti-demo-lane",
    "harness": "anti-demo-harness-sha256",
    "keep_trust": "anti-demo-keep-trust-bundle-sha256",
    "agent_unit": "anti-demo-agent-unit",
    "watcher_unit": "anti-demo-watcher-unit",
}
#: Each step's bound, from the App or the laptop.
#: The install's, from the end of the VM's reset: everything the startup script bounds on a first
#: install, 1,905 s (the cloud-init wait 300, the packages stage's apt-get 600, three pip attempts
#: of 300 and their 15 s of pauses, the attestation wait 90), and 195 s for the boot and the few
#: steps no bound covers, so the VM's answer, a failure's above all, arrives inside it. It was
#: 1,500 s, already short of one apt-get attempt's worst case before apt-get was tried again.
INSTALL_BOUND_SECONDS = 2100.0
RESET_OPERATION_BOUND_SECONDS = 180.0
METADATA_OPERATION_BOUND_SECONDS = 120.0
#: SSM's 120 s execution bound for one runner request, plus the channel's own round trip.
RUNNER_REQUEST_BOUND_SECONDS = 300.0
GATE_REQUEST_BOUND_SECONDS = 120.0
#: Compute permits ten guest-attribute queries per minute per VM. All channels in this
#: process share that cadence, including the warm's concurrent watcher checks. A throttle
#: delays the next read, never the deadline. The gate's entire wait stays on the lane's clock.
REPLY_POLL_SECONDS = 60.0 / 10
THROTTLED_POLL_SECONDS = 10.0
#: How long the install waits, once the startup script has answered, for the watcher it started
#: to attest the Google files just installed (an attestation from before the reset names others).
WATCHER_ATTESTATION_BOUND_SECONDS = 60.0
#: The same bounds on the VM, inside the startup script.
CLOUD_INIT_WAIT_SECONDS = 300
#: The packages stage's apt-get. Boot-time apt jobs (packagekit, update-notifier, apt-news,
#: esm-cache) can hold apt's locks or leave its lists half fetched, and apt-get then exits 100: one
#: of two runners installing the same image in the same minute failed so (2026-12-03). So each
#: attempt refreshes the lists, then installs; a failed one is made again after a pause of
#: APT_RETRY_SECONDS times its number (20, 40, 60, 80 s), up to APT_ATTEMPTS, and every command runs
#: and waits on dpkg's lock for what is left of APT_BOUND_SECONDS, at most APT_SECONDS. A pause
#: that would end past the bound is not taken: the stage fails then, with the last attempt's words.
APT_SECONDS = 420
APT_ATTEMPTS = 5
APT_RETRY_SECONDS = 20
APT_BOUND_SECONDS = 600
PIP_ATTEMPT_SECONDS = 300
ATTESTATION_WAIT_SECONDS = 90
#: A failed install's answer carries the last lines the failed step printed: at most this many, each
#: cut to this many characters and to printable ASCII, so the answer stays well inside what guest
#: attributes take. The installer's error quotes their end, up to FAILURE_QUOTE_CHARS.
FAILURE_TAIL_LINES = 12
FAILURE_TAIL_CHARS = 200
FAILURE_QUOTE_CHARS = 600
#: runner/gcp_io.py's reply chunks (REPLY_CHUNK_CHARS, REPLY_MAX_CHUNKS), which the startup script
#: writes itself before the venv exists. Mirrored, as the key grammar is; the tests pin the two.
REPLY_CHUNK_CHARS = 3840
REPLY_MAX_CHUNKS = 6
#: A boot-time failure may be published by the previous install's 240-character writer.
LEGACY_REPLY_MAX_CHUNKS = 96

_LANE_ID = re.compile(r"^[a-z][a-z0-9_-]{0,31}$")
_VM_NAME = re.compile(r"^[a-z][a-z0-9-]{0,62}$")
_ZONE = re.compile(r"^[a-z]+-[a-z]+[0-9]-[a-z]$")
_PROJECT = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
#: runner/gcp_runner.py's SECRET_ID and QUEUE_ADDRESS: what its stand-ins accept.
SECRET_ID = re.compile(
    r"^arn:aws:secretsmanager:(?P<region>[a-z0-9-]+):000000000000:secret:"
    r"(?P<name>[A-Za-z_][A-Za-z0-9_-]{0,254})$"
)
QUEUE_ADDRESS = re.compile(
    r"^pubsub://(?P<project>[a-z][a-z0-9-]{4,28}[a-z0-9])/"
    r"(?P<subscription>[A-Za-z][A-Za-z0-9._~+%-]{2,254})$"
)
#: Terraform's runners, topics and control secrets by the lane each serves (infra/gcp
#: round5_runners.tf, round5_control.tf, secrets.tf: ``runner-0`` and ``runner-1``).
LANE_RUNNERS = {"lakebase": "runner-0", "competitor": "runner-1"}


class RunnerInstallError(RuntimeError):
    """A runner's install, request or reply failed. The message names the VM and stage, and for an
    install that failed on the VM, what its failed step printed last (`failure_said`)."""


class RunnerTimeoutError(RunnerInstallError):
    """No timely answer. This is not evidence of a broken seal or a malformed reply."""


def secret_identifier(region: str, name: str) -> str:
    """The ARN-shaped identifier the harness is handed for Secret Manager secret `name`."""

    identifier = f"arn:aws:secretsmanager:{region}:000000000000:secret:{name}"
    if SECRET_ID.fullmatch(identifier) is None:
        raise ValueError("not a Secret Manager secret ID, or not a region")
    return identifier


def queue_address(project: str, subscription: str) -> str:
    """The address the resident agent is handed as its queue URL."""

    address = f"pubsub://{project}/{subscription}"
    if QUEUE_ADDRESS.fullmatch(address) is None:
        raise ValueError("not a project and subscription")
    return address


@dataclass(frozen=True)
class RunnerTarget:
    """One runner VM and the lane its resident agent serves."""

    vm_name: str
    zone: str
    lane_id: str
    queue_address: str
    control_secret: str
    control_secret_id: str
    project: str

    def __post_init__(self) -> None:
        if _VM_NAME.fullmatch(self.vm_name) is None:
            raise ValueError("not a VM name")
        if _ZONE.fullmatch(self.zone) is None:
            raise ValueError("not a zone")
        if _LANE_ID.fullmatch(self.lane_id) is None:
            raise ValueError("not a lane ID")
        if QUEUE_ADDRESS.fullmatch(self.queue_address) is None:
            raise ValueError("not a Pub/Sub queue address")
        if SECRET_ID.fullmatch(self.control_secret) is None:
            raise ValueError("not a Secret Manager secret identifier")
        if _PROJECT.fullmatch(self.project) is None:
            raise ValueError("not a project")

    @property
    def unit_name(self) -> str:
        return f"lakebase-anti-demo-round5-{self.lane_id}.service"

    @property
    def watcher_unit_name(self) -> str:
        return "lakebase-anti-demo-round5-watcher.service"

    @property
    def attestation_path(self) -> str:
        return f"/run/lakebase-anti-demo-round5-{self.lane_id}.attestation.json"

    @property
    def gcp_attestation_path(self) -> str:
        return f"/run/lakebase-anti-demo-round5-{self.lane_id}.gcp-attestation.json"

    @property
    def active_registry(self) -> str:
        return f"{JOB_ROOT}/resident-{self.lane_id}-active.json"


def runner_targets(outputs: Mapping[str, Any], *, project: str, region: str) -> list[RunnerTarget]:
    """Both lanes' runners, from Terraform's outputs (`round5_runners`, `round5_control`,
    `secrets`). `region` only has to be the same in every identifier one request carries."""

    runners = outputs.get("round5_runners") or {}
    control = outputs.get("round5_control") or {}
    control_secrets = (outputs.get("secrets") or {}).get("runner_control") or {}
    missing = set(LANE_RUNNERS.values()) - set(runners)
    if missing or set(LANE_RUNNERS.values()) - set(control) or (
            set(LANE_RUNNERS.values()) - set(control_secrets)):
        raise RunnerInstallError(
            "Terraform's outputs name no Round 5 runners: is round5_runner_count 2?")
    targets = []
    for lane, key in LANE_RUNNERS.items():
        runner = runners[key]
        secret_id = str(control_secrets[key].get("secret_id") or "")
        targets.append(RunnerTarget(
            vm_name=str(runner["name"]), zone=str(runner["zone"]).rsplit("/", 1)[-1],
            lane_id=lane,
            queue_address=queue_address(project, str(control[key]["subscription"])),
            control_secret=secret_identifier(region, secret_id), control_secret_id=secret_id,
            project=project))
    return targets


@dataclass(frozen=True)
class RunnerInstall:
    """What one runner proved: its trust bundle, and the resident agent now running."""

    vm_name: str
    trust_bundle_sha256: str
    pid: int
    process_boot_id: str
    trust_bundle_kept: bool


# --- The archive ---------------------------------------------------------------------------------


def installed_files() -> tuple[str, ...]:
    return (*RUNNER_ASSETS, *GCP_RUNNER_ASSETS)


def _source(name: str) -> Path:
    return RUNNER_ROOT / name


def gcp_asset_sha256s() -> dict[str, str]:
    return {name: hashlib.sha256(_source(name).read_bytes()).hexdigest()
            for name in GCP_RUNNER_ASSETS}


def gcp_runner_sha256() -> str:
    """The Google half's digest, as runner/gcp_runner.py attests what it loaded."""

    digest = hashlib.sha256()
    for name in GCP_RUNNER_ASSETS:
        digest.update(name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(_source(name).read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


def runner_archive() -> bytes:
    """Every installed file, as one tar.gz. Deterministic: a retry uploads the same bytes."""

    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w", format=tarfile.PAX_FORMAT) as archive:
        for name in installed_files():
            data = _source(name).read_bytes()
            info = tarfile.TarInfo(name)
            info.size, info.mtime = len(data), 0
            info.mode = 0o755 if name.endswith((".sh", ".py")) else 0o644
            archive.addfile(info, io.BytesIO(data))
    return gzip.compress(stream.getvalue(), mtime=0)


def archive_object_name(prefix: str, archive_sha256: str) -> str:
    """Where the archive lives in the bucket, named for its digest."""

    return f"{prefix.strip('/')}/round5-runner-{archive_sha256[:16]}.tar.gz"


# --- The units and the startup script ------------------------------------------------------------


def _environment_lines(target: RunnerTarget, *, pooled_port: int,
                       require_tls_hosts: Iterable[str], master_secret_id: str = "",
                       master_login: str = "postgres") -> list[str]:
    hosts = ",".join(sorted(set(require_tls_hosts)))
    return [
        # The project, not a secret: the agent reads its control DSN from Secret Manager as the
        # VM's attached account. A spawned fan-in worker inherits these (runner/gcp_runner.py).
        f"Environment=ANTI_DEMO_GCP_PROJECT={target.project}",
        # Where the competitor lane's bout clients connect: the managed pool, on the instance's
        # own private address.
        f"Environment=ANTI_DEMO_POOLED_PORT={pooled_port}",
        # The addresses whose connections take sslmode=require (design decision 3).
        f"Environment=ANTI_DEMO_REQUIRE_TLS_HOSTS={hosts}",
        # The secret holding the r5 cluster's admin password (Terraform's, a bare string) and its
        # login: the stand-in hands that one secret to the harness as the JSON it reads.
        f"Environment=ANTI_DEMO_MASTER_SECRET={master_secret_id}",
        f"Environment=ANTI_DEMO_MASTER_LOGIN={master_login}",
    ]


def agent_unit_text(target: RunnerTarget, *, pooled_port: int = POOLED_PORT,
                    require_tls_hosts: Iterable[str] = (), master_secret_id: str = "",
                    master_login: str = "postgres") -> str:
    return "\n".join((
        "[Unit]",
        "Description=Lakebase Anti-Demo Round 5 resident runner (Google Cloud)",
        "After=network-online.target",
        "Wants=network-online.target",
        "",
        "[Service]",
        "Type=simple",
        *_environment_lines(target, pooled_port=pooled_port, require_tls_hosts=require_tls_hosts,
                            master_secret_id=master_secret_id, master_login=master_login),
        (f"ExecStart={GCP_RUNNER_PATH} --resident-agent {target.lane_id} 0 "
         f"{target.queue_address} {target.control_secret}"),
        "Restart=always",
        "RestartSec=2",
        "",
        "[Install]",
        "WantedBy=multi-user.target",
        "",
    ))


def watcher_unit_text(target: RunnerTarget, *, pooled_port: int = POOLED_PORT,
                      require_tls_hosts: Iterable[str] = (), master_secret_id: str = "",
                      master_login: str = "postgres") -> str:
    return "\n".join((
        "[Unit]",
        "Description=Lakebase Anti-Demo Round 5 request watcher (Google Cloud)",
        "After=network-online.target",
        "Wants=network-online.target",
        "",
        "[Service]",
        "Type=simple",
        *_environment_lines(target, pooled_port=pooled_port, require_tls_hosts=require_tls_hosts,
                            master_secret_id=master_secret_id, master_login=master_login),
        f"ExecStart={GCP_RUNNER_PATH} --watch",
        "Restart=always",
        "RestartSec=2",
        "",
        "[Install]",
        "WantedBy=multi-user.target",
        "",
    ))


_STARTUP_SCRIPT = r"""#!/bin/sh
# Lakebase anti-demo, Round 5 runner: the install the installer drives through this VM's metadata
# and a reset (server/gcp_round5_runner.py). It publishes what it proved into guest attributes
# under anti-demo/install-<nonce>__..., where the installer reads it. POSIX sh; every stage named.
set -eu
umask 022
MD=http://metadata.google.internal/computeMetadata/v1
ROOT=@INSTALL_ROOT@
STAGE_ROOT="${ROOT}.next"
LOG=@INSTALL_LOG@
JOB_ROOT=@JOB_ROOT@
OUT=$(mktemp)
ERR=$(mktemp)
# What the step that ran last printed, and which command and attempt failed, for a failed install's
# answer (publish): the packages stage's apt-get keeps both.
STEP_OUT=$(mktemp)
FAILED_STEP=
stage=bootstrap
md() {
  curl -sf --retry 3 --retry-connrefused --max-time 10 --retry-max-time 20 \
    -H 'Metadata-Flavor: Google' "$MD/instance/attributes/$1"
}
# One field of this install's answer: the key is one segment, <reply id>__<field> (a guest
# attribute is exactly NAMESPACE/KEY; a key with a slash is refused with 400). Retry transient
# failures only. A failed chunk or count stops publication, not the cleanup of the temp files.
ga_failed=0
ga() {
  [ "$ga_failed" -eq 0 ] || return 0
  curl -sf --retry 6 --retry-connrefused --max-time 10 --retry-max-time 70 -X PUT \
    -H 'Metadata-Flavor: Google' --data-binary "$2" \
    "$MD/instance/guest-attributes/@GUEST_NAMESPACE@/${REPLY_ID}@KEY_SEPARATOR@$1" \
    >/dev/null 2>&1 || ga_failed=1
}
# One apt-get command of the packages stage, given what is left of the stage's bound (and no more
# than one command's bound) to run in and to wait on dpkg's lock. Its output goes to the install
# log and is kept in STEP_OUT; a failure names itself in FAILED_STEP.
apt_get() {
  left=$(( apt_until - $(date +%s) ))
  [ "$left" -le @APT_SECONDS@ ] || left=@APT_SECONDS@
  [ "$left" -ge 1 ] || left=1
  if env DEBIAN_FRONTEND=noninteractive timeout "$left" apt-get -o DPkg::Lock::Timeout="$left" \
      -y -qq $* >"$STEP_OUT" 2>&1; then
    code=0
  else
    code=$?
    FAILED_STEP="apt-get $* failed on attempt $attempt of @APT_ATTEMPTS@ (exit $code)"
  fi
  cat "$STEP_OUT" >>"$LOG"
  return "$code"
}
NONCE=$(md @KEY_NONCE@ 2>/dev/null || true)
if [ -z "$NONCE" ]; then
  exit 0  # created, not yet installed: the installer writes the metadata, then resets
fi
REPLY_ID="install-$NONCE"
publish() {
  status=$?
  if [ "$status" -ne 0 ]; then
    # What the failed step printed last, for the installer's error: an apt-get command's own
    # output and which attempt it was, or else the stage's stderr. Printable ASCII alone, and a
    # bounded number of bounded lines, so the answer stays small.
    if [ -n "$FAILED_STEP" ]; then echo "ANTI_DEMO_FAILED=$FAILED_STEP" >>"$OUT"; fi
    if [ -s "$STEP_OUT" ]; then said=$STEP_OUT; else said=$ERR; fi
    tr -cd '\11\12\40-\176' <"$said" | sed '/^[[:space:]]*$/d' | tail -n @TAIL_LINES@ \
      | cut -c 1-@TAIL_CHARS@ | sed 's/^/ANTI_DEMO_TAIL=/' >>"$OUT"
    echo "ANTI_DEMO_STAGE=$stage" >>"$ERR"
  fi
  echo "ANTI_DEMO_EXIT=$status" >>"$OUT"
  if [ -x "$ROOT/venv/bin/python3.12" ] && [ -f "$ROOT/gcp_runner.py" ]; then
    "$ROOT/venv/bin/python3.12" -I "$ROOT/gcp_runner.py" --publish-reply \
      "$REPLY_ID" "$status" "$OUT" "$ERR" || {
      if [ -s "$ERR" ]; then ga @REPLY_ERROR@ "$(tail -c 200 "$ERR")"; fi
      ga @REPLY_STATUS@ "publish_failed:$status"
    }
  else
    # No venv yet, so the answer is the shell's, in runner/gcp_io.py's encoding: the output
    # gzipped, in base64, cut into its chunks; and no chunk at all past the most that writer
    # sends, as it refuses a reply it would have to cut.
    ga @REPLY_ERROR@ "$(tail -c 200 "$ERR")"
    blob=$(gzip -cn "$OUT" | base64 | tr -d '\n')
    count=0
    if [ "${#blob}" -le @REPLY_MAX_CHARS@ ]; then
      for chunk in $(printf '%s' "$blob" | fold -w @REPLY_CHUNK_CHARS@); do
        ga "@REPLY_CHUNK@@KEY_SEPARATOR@$count" "$chunk"
        count=$((count + 1))
      done
    fi
    ga @REPLY_COUNT@ "$count"
    ga @REPLY_STATUS@ "done:$status"
  fi
  rm -f "$OUT" "$ERR" "$STEP_OUT"
  if [ "$ga_failed" -ne 0 ]; then echo "Guest attribute publication failed" >>"$LOG"; fi
}
trap publish EXIT
exec >>"$OUT" 2>>"$ERR"
stage=inputs
OBJECT=$(md @KEY_OBJECT@)
SHA=$(md @KEY_SHA256@)
BUCKET=$(md @KEY_BUCKET@)
LANE=$(md @KEY_LANE@)
KEEP_TRUST=$(md @KEY_KEEP_TRUST@ 2>/dev/null || true)
AGENT_UNIT=$(md @KEY_AGENT_UNIT@)
WATCHER_UNIT=$(md @KEY_WATCHER_UNIT@)
UNIT="lakebase-anti-demo-round5-$LANE.service"
WATCHER=lakebase-anti-demo-round5-watcher.service
ATTESTATION="/run/lakebase-anti-demo-round5-$LANE.attestation.json"
GCP_ATTESTATION="/run/lakebase-anti-demo-round5-$LANE.gcp-attestation.json"
stage=idle
test ! -e "$JOB_ROOT/resident-$LANE-active.json"
stage=stop
if systemctl cat "$UNIT" >/dev/null 2>&1; then
  echo "OLD_PID=$(systemctl show "$UNIT" -p MainPID --value)"
  if [ -e "$ATTESTATION" ]; then
    python3 -c "import json, sys; print('OLD_PROCESS_BOOT=' + str(json.load(open(sys.argv[1])) \
.get('runner_process_boot_id', '')))" "$ATTESTATION"
  fi
  systemctl stop "$UNIT"
else
  echo OLD_PID=0
fi
systemctl stop "$WATCHER" >/dev/null 2>&1 || true
rm -f "$ATTESTATION" "$GCP_ATTESTATION"
stage=packages
timeout @CLOUD_INIT_WAIT@ cloud-init status --wait >/dev/null 2>&1 || true
if ! python3.12 -c 'import ensurepip' >/dev/null 2>&1; then
  # Boot-time apt jobs can hold apt's locks or leave its lists half fetched, and apt-get then
  # exits 100. So a failed attempt is made again, after a longer pause each time, inside the
  # stage's bound; each attempt refreshes the lists before it installs.
  apt_until=$(( $(date +%s) + @APT_BOUND@ ))
  attempt=1
  until apt_get update && apt_get install python3.12-venv; do
    pause=$(( attempt * @APT_RETRY@ ))
    [ "$attempt" -lt @APT_ATTEMPTS@ ] || exit "$code"
    if [ $(( $(date +%s) + pause )) -ge "$apt_until" ]; then
      FAILED_STEP="$FAILED_STEP, too little of the stage's @APT_BOUND@ s left to try again"
      exit "$code"
    fi
    sleep "$pause"
    attempt=$((attempt + 1))
  done
  : >"$STEP_OUT"
  FAILED_STEP=
fi
python3.12 -c 'import ensurepip'
stage=updates
systemctl disable --now apt-daily-upgrade.timer apt-daily.timer >/dev/null 2>&1 || true
stage=download
rm -rf "$STAGE_ROOT"
install -d -m 0755 "$STAGE_ROOT" "$ROOT" "$JOB_ROOT"
TOKEN=$(curl -sf -H 'Metadata-Flavor: Google' "$MD/instance/service-accounts/default/token" \
  | python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])')
ENCODED=$(python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' \
  "$OBJECT")
curl -sf -H "Authorization: Bearer $TOKEN" \
  "https://storage.googleapis.com/storage/v1/b/$BUCKET/o/$ENCODED?alt=media" \
  -o "$STAGE_ROOT/.assets.tar.gz"
unset TOKEN
echo "$SHA  $STAGE_ROOT/.assets.tar.gz" | sha256sum -c - >/dev/null
echo "ARCHIVE=$SHA"
stage=archive
tar -xzf "$STAGE_ROOT/.assets.tar.gz" -C "$STAGE_ROOT"
rm -f "$STAGE_ROOT/.assets.tar.gz"
stage=venv
REQ_SHA=$(sha256sum "$STAGE_ROOT/requirements-round5-gcp.txt" | cut -d ' ' -f 1)
KEPT_REQ_SHA=$(cat "$ROOT/venv/.requirements.sha256" 2>/dev/null || true)
if [ -x "$ROOT/venv/bin/python3.12" ] && [ "$KEPT_REQ_SHA" = "$REQ_SHA" ]; then
  echo VENV=kept
else
  python3.12 -m venv "$STAGE_ROOT/venv"
  stage=dependencies
  attempt=1
  until timeout @PIP_ATTEMPT@ "$STAGE_ROOT/venv/bin/pip" install --disable-pip-version-check \
      --no-cache-dir --retries 2 --timeout 15 -r "$STAGE_ROOT/requirements-round5-gcp.txt" \
      >>"$LOG" 2>&1; do
    [ "$attempt" -lt 3 ]
    sleep $((attempt * 5))
    attempt=$((attempt + 1))
  done
  echo "$REQ_SHA" > "$STAGE_ROOT/venv/.requirements.sha256"
  rm -rf "$ROOT/venv.old"
  if [ -e "$ROOT/venv" ]; then mv "$ROOT/venv" "$ROOT/venv.old"; fi
  mv "$STAGE_ROOT/venv" "$ROOT/venv"
  rm -rf "$ROOT/venv.old"
  echo VENV=rebuilt
fi
stage=permissions
for name in @INSTALLED_FILES@; do
  case "$name" in
    *.sh|*.py) mode=0755 ;;
    *) mode=0644 ;;
  esac
  install -m "$mode" "$STAGE_ROOT/$name" "$ROOT/$name.next"
  mv "$ROOT/$name.next" "$ROOT/$name"
done
rm -rf "$STAGE_ROOT"
stage=trust
BUNDLE=@TRUST_BUNDLE_PATH@
BUNDLE_SHA=$(sha256sum "$BUNDLE" 2>/dev/null | cut -d ' ' -f 1 || true)
if [ -n "$KEEP_TRUST" ] && [ -s "$BUNDLE" ] && [ "$BUNDLE_SHA" = "$KEEP_TRUST" ]; then
  echo TRUST_BUNDLE=kept
else
  test -s @SYSTEM_CA_BUNDLE@
  cp @SYSTEM_CA_BUNDLE@ "$BUNDLE.tmp"
  chmod 0644 "$BUNDLE.tmp"
  mv "$BUNDLE.tmp" "$BUNDLE"
  echo TRUST_BUNDLE=rebuilt
fi
stage=checksums
"$ROOT/venv/bin/python3.12" -I - <<'PY'
import hashlib, pathlib
root = pathlib.Path('@INSTALL_ROOT@')
def digest(names):
    total = hashlib.sha256()
    for name in names:
        value = (root / name).read_bytes()
        total.update(name.encode()); total.update(b'\0')
        total.update(value); total.update(b'\0')
        print('ASSET=' + name + ':' + hashlib.sha256(value).hexdigest())
    return total.hexdigest()
print('HARNESS=' + digest(@RUNNER_ASSETS@))
print('GCP=' + digest(@GCP_RUNNER_ASSETS@))
print('TRUST=' + hashlib.sha256(pathlib.Path('@TRUST_BUNDLE_PATH@').read_bytes()).hexdigest())
PY
stage=unit
printf '%s' "$AGENT_UNIT" | base64 -d > "/etc/systemd/system/$UNIT"
printf '%s' "$WATCHER_UNIT" | base64 -d > "/etc/systemd/system/$WATCHER"
chmod 0644 "/etc/systemd/system/$UNIT" "/etc/systemd/system/$WATCHER"
systemctl daemon-reload
systemctl enable --now "$WATCHER" >>"$LOG" 2>&1
systemctl enable --now "$UNIT" >>"$LOG" 2>&1
stage=attestation
deadline=$(( $(date +%s) + @ATTESTATION_WAIT@ ))
until systemctl is-active --quiet "$UNIT" && [ -s "$ATTESTATION" ] && [ -s "$GCP_ATTESTATION" ]; do
  [ "$(date +%s)" -lt "$deadline" ]
  sleep 1
done
new_pid=$(systemctl show "$UNIT" -p MainPID --value)
[ "$new_pid" -gt 0 ]
"$ROOT/venv/bin/python3.12" -I - "$new_pid" "$ATTESTATION" "$GCP_ATTESTATION" <<'PY'
import json, sys
pid = int(sys.argv[1])
harness = json.load(open(sys.argv[2]))
gcp = json.load(open(sys.argv[3]))
assert int(harness.get('pid', 0)) == pid and int(gcp.get('pid', 0)) == pid
print('NEW_PID=' + str(pid))
print('NEW_PROCESS_BOOT=' + str(harness.get('runner_process_boot_id', '')))
print('LOADED_HARNESS=' + str(harness.get('runner_harness_sha256', '')))
print('LOADED_GCP=' + str(gcp.get('gcp_runner_sha256', '')))
PY
systemctl is-active --quiet "$WATCHER"
echo INSTALL=ok
"""


def startup_script() -> str:
    """The VM's startup script: the same text on every runner, every value from its metadata."""

    replacements = {
        "@INSTALL_ROOT@": INSTALL_ROOT,
        "@INSTALL_LOG@": INSTALL_LOG,
        "@JOB_ROOT@": JOB_ROOT,
        "@GUEST_NAMESPACE@": GUEST_NAMESPACE,
        "@KEY_SEPARATOR@": GUEST_KEY_SEPARATOR,
        "@REPLY_STATUS@": REPLY_STATUS,
        "@REPLY_ERROR@": REPLY_ERROR,
        "@REPLY_COUNT@": REPLY_COUNT,
        "@KEY_NONCE@": METADATA_KEYS["nonce"],
        "@KEY_OBJECT@": METADATA_KEYS["object"],
        "@KEY_SHA256@": METADATA_KEYS["sha256"],
        "@KEY_BUCKET@": METADATA_KEYS["bucket"],
        "@KEY_LANE@": METADATA_KEYS["lane"],
        "@KEY_KEEP_TRUST@": METADATA_KEYS["keep_trust"],
        "@KEY_AGENT_UNIT@": METADATA_KEYS["agent_unit"],
        "@KEY_WATCHER_UNIT@": METADATA_KEYS["watcher_unit"],
        "@CLOUD_INIT_WAIT@": str(CLOUD_INIT_WAIT_SECONDS),
        "@APT_SECONDS@": str(APT_SECONDS),
        "@APT_ATTEMPTS@": str(APT_ATTEMPTS),
        "@APT_RETRY@": str(APT_RETRY_SECONDS),
        "@APT_BOUND@": str(APT_BOUND_SECONDS),
        "@TAIL_LINES@": str(FAILURE_TAIL_LINES),
        "@TAIL_CHARS@": str(FAILURE_TAIL_CHARS),
        "@REPLY_CHUNK@": REPLY_CHUNK,
        "@REPLY_CHUNK_CHARS@": str(REPLY_CHUNK_CHARS),
        "@REPLY_MAX_CHARS@": str(REPLY_CHUNK_CHARS * REPLY_MAX_CHUNKS),
        "@PIP_ATTEMPT@": str(PIP_ATTEMPT_SECONDS),
        "@ATTESTATION_WAIT@": str(ATTESTATION_WAIT_SECONDS),
        "@INSTALLED_FILES@": " ".join(installed_files()),
        "@TRUST_BUNDLE_PATH@": str(TRUST_BUNDLE_PATH),
        "@SYSTEM_CA_BUNDLE@": SYSTEM_CA_BUNDLE,
        "@RUNNER_ASSETS@": repr(tuple(RUNNER_ASSETS)),
        "@GCP_RUNNER_ASSETS@": repr(GCP_RUNNER_ASSETS),
    }
    text = _STARTUP_SCRIPT
    for token, value in replacements.items():
        text = text.replace(token, value)
    unresolved = re.findall(r"@[A-Z_0-9]+@", text)
    if unresolved:
        raise RunnerInstallError(f"the startup script has unresolved tokens: {unresolved}")
    return text


# --- The channel: requests through metadata, answers in guest attributes -------------------------


@dataclass(frozen=True)
class Reply:
    request_id: str
    status: int
    stdout: str
    stderr: str


def _values(stdout: str) -> dict[str, str]:
    return dict(line.split("=", 1) for line in stdout.splitlines() if "=" in line)


#: One request at a time per runner VM, across this whole process: a lock per (zone, VM), from the
#: metadata write through the reply. The watcher takes one request at a time. A second write
#: replaces the first before the watcher has read it, and the watcher clears earlier answers
#: when it takes a new request, so two requests in flight on one VM can lose one of them. The calls
#: come from `asyncio.to_thread` workers and from more than one channel (each Round 5 engine makes
#: its own), so the registry is the module's, guarded by its own lock.
_REQUEST_LOCKS: dict[tuple[str, str], threading.Lock] = {}
_REQUEST_LOCKS_GUARD = threading.Lock()


def _request_lock(zone: str, vm: str) -> threading.Lock:
    with _REQUEST_LOCKS_GUARD:
        return _REQUEST_LOCKS.setdefault((zone, vm), threading.Lock())


def _check_probe_cancelled(cancel_event: threading.Event | None) -> None:
    if cancel_event is not None and cancel_event.is_set():
        raise CancelledError("Round 5 runner probe superseded")


class _GuestReadExpired(Exception):
    """Authentication or pacing used the remaining wait before the read could be sent."""


class GuestReadBudget:
    """The next permitted read of each VM, shared even across concurrent warm engines."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._next: dict[tuple[str, str, str], float] = {}

    def reserve(self, key: tuple[str, str, str], now: float, interval: float) -> float:
        """Take the slot if due. Otherwise return how long to wait before trying again."""

        with self._lock:
            due = self._next.get(key, now)
            if due > now:
                return due - now
            self._next[key] = now + interval
            return 0.0

    def defer(self, key: tuple[str, str, str], until: float) -> None:
        with self._lock:
            self._next[key] = max(self._next[key], until)


_GUEST_READS = GuestReadBudget()


def _wait_compute(api: GcpClient, vm: str, operation: Mapping[str, Any], *,
                  stage: str, bound_seconds: float) -> None:
    """A reply cannot prove that Compute accepted this metadata write or reset."""

    outcome, _detail = api.wait_compute_operation(operation, bound_seconds=bound_seconds)
    if outcome != "Succeeded":
        failure = RunnerTimeoutError if outcome == "Timeout" else RunnerInstallError
        raise failure(f"Round 5 runner {vm}'s {stage} operation: {outcome}")


def _set_metadata_items(api: GcpClient, zone: str, vm: str, items: Mapping[str, str]) -> dict:
    """Several metadata items in one read-modify-write under the fingerprint (a private helper
    over the client; `GcpClient.set_metadata_item` writes one)."""

    current = api.get_compute_instance(zone, vm)
    if current is None:
        raise RunnerInstallError(f"Round 5 runner {vm} does not exist")
    metadata = current.get("metadata") if isinstance(current.get("metadata"), dict) else {}
    kept = [item for item in metadata.get("items") or []
            if isinstance(item, dict) and item.get("key") not in items]
    body = {"fingerprint": metadata.get("fingerprint"),
            "items": [*kept, *({"key": key, "value": value} for key, value in items.items())]}
    url = f"{COMPUTE}/{api.compute_instance_path(zone, vm)}/setMetadata"
    response = api.request("POST", url, body)
    if response.status != 200 or not isinstance(response.body, dict):
        raise RunnerInstallError(f"Round 5 runner {vm}'s metadata was not written "
                                 f"(HTTP {response.status})")
    return response.body


class RunnerChannel:
    """The Run Command stand-in: one request at a time per VM, bounded, answered or refused.

    The channel alone retries guest reads. A throttle or network wait consumes the same bound
    as an ordinary poll; no read gets a second budget inside the HTTP client.
    """

    def __init__(self, api: GcpClient, *, zone: str,
                 sleep: Callable[[float], None] = time.sleep,
                 clock: Callable[[], float] = time.monotonic,
                 poll_seconds: float = REPLY_POLL_SECONDS,
                 read_budget: GuestReadBudget = _GUEST_READS,
                 report: Callable[[str], None] | None = None) -> None:
        if _ZONE.fullmatch(zone) is None:
            raise ValueError("not a zone")
        self._api = api
        self._zone = zone
        self._sleep = sleep
        self._clock = clock
        self._poll = max(REPLY_POLL_SECONDS, poll_seconds)
        self._budget = read_budget
        self._report = report if report is not None else logger.warning
        self._throttled: set[str] = set()

    @property
    def zone(self) -> str:
        return self._zone

    def attributes(self, vm: str, *,
                   cancel_event: threading.Event | None = None) -> dict[str, str]:
        for values in self._reads(vm, bound_seconds=WATCHER_ATTESTATION_BOUND_SECONDS,
                                  cancel_event=cancel_event):
            if values is not None:
                return values
        raise RunnerTimeoutError(f"Round 5 runner {vm}'s guest attributes did not answer")

    def _reads(self, vm: str, *, bound_seconds: float,
               cancel_event: threading.Event | None = None) -> Iterator[dict[str, str] | None]:
        """Paced snapshots until the deadline. None records a throttle for the timeout note."""

        key = (self._api.project, self._zone, vm)
        deadline = self._clock() + bound_seconds
        reminted = False

        def before_send() -> float:
            nonlocal admitted
            while True:
                _check_probe_cancelled(cancel_event)
                now = self._clock()
                if now >= deadline:
                    raise _GuestReadExpired
                delay = self._budget.reserve(key, now, self._poll)
                if not delay:
                    admitted = True
                    return deadline - now
                # Another channel may take the slot while we wait. Never hold the budget
                # lock here. A cancelled probe must wake even during a long Retry-After.
                pause = min(delay, deadline - now)
                if cancel_event is not None and self._sleep is time.sleep:
                    cancel_event.wait(pause)
                else:
                    self._sleep(pause)

        while self._clock() < deadline:
            _check_probe_cancelled(cancel_event)
            admitted = False
            try:
                if isinstance(self._api, GcpClient):
                    values = self._api.guest_attributes(self._zone, vm, GUEST_NAMESPACE,
                                                        before_send=before_send)
                else:
                    # A direct reader has no token mint between this call and its send.
                    values = self._api.guest_attributes(self._zone, vm, GUEST_NAMESPACE,
                                                        timeout=before_send())
            except _GuestReadExpired:
                return
            except GcpError as error:
                if not admitted:  # credential source failed; no guest read to back off
                    raise
                if error.status == 401 and not reminted:
                    reminted = True  # the client dropped the rejected token
                    continue
                if error.status not in (None, 408, 429, 500, 502, 503, 504):
                    raise
                delay = error.retry_after
                if error.status in (429, 503):
                    delay = max(delay, THROTTLED_POLL_SECONDS)
                self._budget.defer(key, self._clock() + delay)
                if error.status == 429:
                    if vm not in self._throttled:
                        self._throttled.add(vm)
                        self._report(
                            f"Round 5 runner {vm}: Compute throttled a guest-attribute read "
                            "(HTTP 429); still waiting within the original deadline")
                    yield None
                continue
            _check_probe_cancelled(cancel_event)
            if self._clock() > deadline:
                return
            reminted = False
            yield values

    def vm_running(self, vm: str) -> bool:
        instance = self._api.get_compute_instance(self._zone, vm)
        return instance is not None and str(instance.get("status") or "") == "RUNNING"

    def watcher_ready(self, vm: str, *,
                      cancel_event: threading.Event | None = None) -> str | None:
        """The watcher's boot and pid, or None while no watcher has attested on this VM."""

        _check_probe_cancelled(cancel_event)
        if not self.vm_running(vm):
            return None
        return self.attributes(vm, cancel_event=cancel_event).get(WATCHER_READY_KEY) or None

    def watcher_attested(self, vm: str, gcp_sha256: str, *, bound_seconds: float) -> str:
        """Wait for the watcher's attestation of the Google files `gcp_sha256` names, and return
        its boot and pid. A watcher yet to write, or an attestation left from before the reset
        that names other files, is waited out within `bound_seconds`."""

        ready, throttled = "", False
        for values in self._reads(vm, bound_seconds=bound_seconds):
            throttled = throttled or values is None
            if values is not None:
                ready = values.get(WATCHER_READY_KEY) or ""
                if ready and values.get(WATCHER_GCP_KEY) == gcp_sha256:
                    return ready
        note = " (Compute throttled its guest-attribute reads)" if throttled else ""
        if not ready:
            raise RunnerTimeoutError(f"Round 5 runner {vm}'s watcher did not attest{note}")
        raise RunnerInstallError(
            f"Round 5 runner {vm}'s watcher attests other Google files than the local ones{note}")

    def reply(self, vm: str, reply_id: str, *, bound_seconds: float,
              cancel_event: threading.Event | None = None) -> Reply:
        """Wait for the reply named `reply_id` in the VM's guest attributes."""

        status_key = flat_key(reply_id, REPLY_STATUS)  # a bad ID is refused before any wait
        gate = reply_id.startswith("gate-")
        throttled = False
        for values in self._reads(vm, bound_seconds=bound_seconds,
                                  cancel_event=cancel_event if gate else None):
            throttled = throttled or values is None
            if values is not None and gate:
                # The slot may still contain the previous probe's success. Only
                # this request can prove the current gate. Old runners reply below.
                request_id, separator, verdict = values.get(GATE_REPLY_KEY, "").partition(":")
                if separator and request_id == reply_id:
                    return Reply(request_id=reply_id, status=0, stdout=verdict, stderr="")
            if values is not None and status_key in values:
                return self._decode(vm, reply_id, values[status_key], values)
        note = " (Compute throttled its guest-attribute reads)" if throttled else ""
        raise RunnerTimeoutError(
            f"Round 5 runner {vm} gave no answer to {reply_id} within {bound_seconds:.0f} s{note}")

    @staticmethod
    def _decode(vm: str, reply_id: str, status: str, values: Mapping[str, str]) -> Reply:
        def decode_reply(chunks: list[str]) -> str:
            # runner/gcp_io.py's encoding: gzip, base64, cut into guest-attribute-sized chunks.
            blob = "".join(chunks)
            if not all(chunks) or len(blob) > REPLY_CHUNK_CHARS * REPLY_MAX_CHUNKS:
                raise ValueError("bad reply size")
            return gzip.decompress(base64.b64decode(blob, validate=True)).decode("utf-8")

        # The watcher leaves `err` unwritten when stderr is empty (runner/gcp_io.publish_reply).
        stderr = values.get(flat_key(reply_id, REPLY_ERROR), "")
        if status == "too_large":
            raise RunnerInstallError(
                f"Round 5 runner {vm}'s answer is too large for guest attributes: {stderr}")
        if not re.fullmatch(r"done:-?[0-9]{1,3}", status):
            # The startup script's own fallback (`publish_failed:<status>`) names its stage.
            stages = re.findall(r"ANTI_DEMO_STAGE=([a-z_]{1,32})", stderr)
            stage = f" at stage {stages[-1]}" if stages else ""
            raise RunnerInstallError(
                f"Round 5 runner {vm} answered {reply_id} with {status!r}{stage}")
        try:
            count = int(values[flat_key(reply_id, REPLY_COUNT)])
            # Only the shell's oversized failure report has no chunks. Missing fields,
            # corrupt gzip (an OSError) and bad counts are protocol faults, not timeouts.
            if not 0 <= count <= LEGACY_REPLY_MAX_CHUNKS or (
                    count == 0 and (not reply_id.startswith("install-") or int(status[5:]) == 0)):
                raise ValueError("bad reply count")
            chunks = [values[flat_key(reply_id, REPLY_CHUNK, str(index))]
                      for index in range(count)]
            stdout = decode_reply(chunks) if chunks else ""
        except (KeyError, ValueError, OSError, EOFError, zlib.error):
            raise RunnerInstallError(f"Round 5 runner {vm}'s answer to {reply_id} is "
                                     "incomplete") from None
        return Reply(request_id=reply_id, status=int(status[5:]), stdout=stdout, stderr=stderr)

    def request(self, vm: str, kind: str, payload: str, *, bound_seconds: float,
                cancel_event: threading.Event | None = None) -> Reply:
        """One request to the VM's watcher, and its answer.

        One at a time per VM, by construction (`_REQUEST_LOCKS`): a request waits for the one in
        flight on its VM to be answered before it writes its own. Every Round 5 warm sends two at
        once to the competitor's runner (the engine gathers the setup's database-only proof, which
        asks the pool's gate, with the lane's capacity preflight, a harness request), and either
        could cost the other its answer: replaced before the watcher read it, or cleared when the
        watcher took the next one. A cancelled warm can withdraw a queued harness. Once the
        metadata write starts, finish its Compute operation under the lock and drain the
        harness's reply. Only an ID-bound gate may abandon its reply.
        """

        if kind not in ("harness", "gate", "ping"):
            raise ValueError("not a request kind")
        if kind == "ping":
            cancel_event = None
        request_id = f"{kind}-{secrets.token_hex(6)}"
        lock = _request_lock(self._zone, vm)
        while True:
            _check_probe_cancelled(cancel_event)
            if lock.acquire(timeout=0.1 if cancel_event is not None else -1):
                break
        try:
            request = {"id": request_id, "kind": kind, "payload": payload,
                       "sent_at": int(time.time())}
            if kind == "gate":
                request["reply_key"] = GATE_REPLY_KEY
            body = json.dumps(request, sort_keys=True, separators=(",", ":"))
            _check_probe_cancelled(cancel_event)
            operation = self._api.set_metadata_item(self._zone, vm, REQUEST_KEY, body)
            _wait_compute(self._api, vm, operation, stage="request metadata",
                          bound_seconds=METADATA_OPERATION_BOUND_SECONDS)
            return self.reply(vm, request_id, bound_seconds=bound_seconds,
                              cancel_event=cancel_event if kind == "gate" else None)
        finally:
            lock.release()


def run_runner_request(channel: RunnerChannel, vm_name: str, *, encoded: str,
                       bound_seconds: float = RUNNER_REQUEST_BOUND_SECONDS,
                       cancel_event: threading.Event | None = None) -> tuple[int, str]:
    """The harness's exit status and stdout for one request, through the watcher."""

    if re.fullmatch(r"[A-Za-z0-9+/=_-]{1,60000}", encoded) is None:
        raise ValueError("not an encoded runner request")
    _check_probe_cancelled(cancel_event)
    options = ({"cancel_event": cancel_event}
               if cancel_event is not None and isinstance(channel, RunnerChannel) else {})
    reply = channel.request(vm_name, "harness", encoded, bound_seconds=bound_seconds, **options)
    return reply.status, reply.stdout


def runner_gate(channel: RunnerChannel, vm_name: str, spec: Mapping[str, Any], *,
                bound_seconds: float = GATE_REQUEST_BOUND_SECONDS,
                cancel_event: threading.Event | None = None) -> dict[str, Any]:
    """The pooled-path gate, run on the runner (the pool answers on the private address only):
    whether one exact transaction committed through the pool, or the port refused.

    A caller cancelling `asyncio.to_thread` sets this probe's `cancel_event` to release
    its worker from the VM queue or reply wait. A superseded probe raises
    `concurrent.futures.CancelledError`; it never supplies a gate verdict.
    """

    _check_probe_cancelled(cancel_event)
    options = ({"cancel_event": cancel_event}
               if cancel_event is not None and isinstance(channel, RunnerChannel) else {})
    reply = channel.request(vm_name, "gate", json.dumps(dict(spec), sort_keys=True),
                            bound_seconds=bound_seconds, **options)
    _check_probe_cancelled(cancel_event)
    if reply.status != 0:
        raise RunnerInstallError(f"Round 5 runner {vm_name}'s gate request failed: "
                                 f"{reply.stderr[-160:]}")
    try:
        answer = json.loads(reply.stdout)
    except ValueError as exc:
        raise RunnerInstallError(f"Round 5 runner {vm_name}'s gate answered no JSON") from exc
    if (not isinstance(answer, dict) or not isinstance(answer.get("committed"), bool)
            or not isinstance(answer.get("refused", False), bool)
            or (answer["committed"] and answer.get("refused"))):
        raise RunnerInstallError(f"Round 5 runner {vm_name}'s gate answer has no verdict")
    return answer


# --- The install ---------------------------------------------------------------------------------


def _object_exists(api: GcpClient, bucket: str, name: str) -> bool:
    response = api.request("GET", f"{STORAGE}/b/{bucket}/o/{urllib.parse.quote(name, safe='')}")
    return response.status == 200


def _upload_object(api: GcpClient, bucket: str, name: str, data: bytes) -> None:
    """The archive's media upload, through the client's own (`GcpClient.upload_object`): retried
    as its writes are, a throttle waited out as the installer's client waits one out. It was sent
    once here, around the client, so one throttled or dropped upload stopped the install."""

    api.upload_object(bucket, name, data, content_type="application/gzip")


def ensure_archive(api: GcpClient, *, bucket: str, prefix: str,
                   upload: Callable[..., None] = _upload_object,
                   exists: Callable[..., bool] = _object_exists) -> tuple[str, str]:
    """The archive in the bucket, uploaded unless its digest is already there."""

    archive = runner_archive()
    digest = hashlib.sha256(archive).hexdigest()
    name = archive_object_name(prefix, digest)
    if not exists(api, bucket, name):
        upload(api, bucket, name, archive)
    return name, digest


def failure_said(stdout: str) -> str:
    """What a failed install's step printed last, from its answer (the startup script's `publish`):
    the command and attempt that failed, then the step's last lines joined by " | ", kept to their
    last FAILURE_QUOTE_CHARS, where apt's own error is. Empty when the answer carries neither."""

    lines = stdout.splitlines()
    failed = [line.removeprefix("ANTI_DEMO_FAILED=") for line in lines
              if line.startswith("ANTI_DEMO_FAILED=")]
    tail = " | ".join(text for line in lines if line.startswith("ANTI_DEMO_TAIL=")
                      if (text := line.removeprefix("ANTI_DEMO_TAIL=").strip()))
    if len(tail) > FAILURE_QUOTE_CHARS:
        tail = "..." + tail[-FAILURE_QUOTE_CHARS:]
    return ": ".join(part for part in (failed[-1] if failed else "", tail) if part)


def _checked_install(stdout: str, vm_name: str, expected_harness_sha256: str) -> tuple[str, bool]:
    assets: dict[str, str] = {}
    for line in stdout.splitlines():
        if line.startswith("ASSET="):
            name, separator, checksum = line.removeprefix("ASSET=").partition(":")
            if separator and _SHA256.fullmatch(checksum):
                assets[name] = checksum
    values = _values(stdout)
    trust = values.get("TRUST", "")
    if _SHA256.fullmatch(trust) is None:
        raise RunnerInstallError(f"Round 5 runner {vm_name} returned no trust bundle checksum")
    if assets != {**runner_asset_sha256s(), **gcp_asset_sha256s()}:
        raise RunnerInstallError(
            f"Round 5 runner {vm_name}'s per-file checksums differ from the local assets")
    if values.get("HARNESS") != expected_harness_sha256:
        raise RunnerInstallError(
            f"Round 5 runner {vm_name}'s harness differs from the sealed local harness")
    if values.get("GCP") != gcp_runner_sha256():
        raise RunnerInstallError(
            f"Round 5 runner {vm_name}'s Google files differ from the local ones")
    return trust, values.get("TRUST_BUNDLE") == "kept"


def configure_runner(
    api: GcpClient,
    channel: RunnerChannel,
    target: RunnerTarget,
    *,
    bucket: str,
    archive_object: str,
    archive_sha256: str,
    expected_harness_sha256: str,
    keep_trust_bundle_sha256: str | None = None,
    require_tls_hosts: Iterable[str] = (),
    pooled_port: int = POOLED_PORT,
    master_secret_id: str = "",
    master_login: str = "postgres",
    report: Callable[[str], None] = lambda _message: None,
) -> RunnerInstall:
    """Install the runner on `target` through its metadata and a reset, and prove what now runs."""

    if _SHA256.fullmatch(expected_harness_sha256) is None:
        raise ValueError("the sealed harness checksum is not a sha256")
    if keep_trust_bundle_sha256 is not None and _SHA256.fullmatch(keep_trust_bundle_sha256) is None:
        raise ValueError("the sealed trust bundle checksum is not a sha256")
    vm = target.vm_name
    nonce = secrets.token_hex(6)
    items = {
        METADATA_KEYS["nonce"]: nonce,
        METADATA_KEYS["object"]: archive_object,
        METADATA_KEYS["sha256"]: archive_sha256,
        METADATA_KEYS["bucket"]: bucket,
        METADATA_KEYS["lane"]: target.lane_id,
        METADATA_KEYS["harness"]: expected_harness_sha256,
        METADATA_KEYS["keep_trust"]: keep_trust_bundle_sha256 or "",
        METADATA_KEYS["agent_unit"]: base64.b64encode(agent_unit_text(
            target, pooled_port=pooled_port, require_tls_hosts=require_tls_hosts,
            master_secret_id=master_secret_id, master_login=master_login).encode()
        ).decode("ascii"),
        METADATA_KEYS["watcher_unit"]: base64.b64encode(watcher_unit_text(
            target, pooled_port=pooled_port, require_tls_hosts=require_tls_hosts,
            master_secret_id=master_secret_id, master_login=master_login).encode()
        ).decode("ascii"),
        "startup-script": startup_script(),
    }
    report(f"Round 5 runner {vm}: writing its install metadata and resetting it")
    operation = _set_metadata_items(api, target.zone, vm, items)
    _wait_compute(api, vm, operation, stage="install metadata",
                  bound_seconds=METADATA_OPERATION_BOUND_SECONDS)
    reset = api.reset_instance(target.zone, vm)
    _wait_compute(api, vm, reset, stage="reset", bound_seconds=RESET_OPERATION_BOUND_SECONDS)
    report(f"Round 5 runner {vm}: installing the harness at boot")
    reply = channel.reply(vm, f"install-{nonce}", bound_seconds=INSTALL_BOUND_SECONDS)
    values = _values(reply.stdout)
    if reply.status != 0 or values.get("ANTI_DEMO_EXIT") != "0":
        stages = re.findall(r"ANTI_DEMO_STAGE=([a-z_]{1,32})", reply.stderr)
        stage = f" at stage {stages[-1]}" if stages else ""
        said = failure_said(reply.stdout)
        raise RunnerInstallError(f"Round 5 runner {vm}'s install failed{stage}"
                                 + (f": {said}" if said else ""))
    trust, kept = _checked_install(reply.stdout, vm, expected_harness_sha256)
    pid = values.get("NEW_PID", "")
    process_boot = values.get("NEW_PROCESS_BOOT", "")
    if (
        not pid.isdigit()
        or int(pid) <= 0
        or process_boot in {"", values.get("OLD_PROCESS_BOOT", "")}
        or values.get("LOADED_HARNESS") != expected_harness_sha256
        or values.get("LOADED_GCP") != gcp_runner_sha256()
    ):
        raise RunnerInstallError(
            f"Round 5 runner {vm}'s resident agent did not attest a new loaded harness")
    # The watcher answers every later request, so it must run the Google files just proved.
    channel.watcher_attested(vm, gcp_runner_sha256(),
                             bound_seconds=WATCHER_ATTESTATION_BOUND_SECONDS)
    return RunnerInstall(vm_name=vm, trust_bundle_sha256=trust, pid=int(pid),
                         process_boot_id=process_boot, trust_bundle_kept=kept)


def configure_runners(
    api: GcpClient,
    channel: RunnerChannel,
    targets: Sequence[RunnerTarget],
    *,
    bucket: str,
    archive_prefix: str,
    expected_harness_sha256: str,
    keep_trust_bundle_sha256: str | None = None,
    require_tls_hosts: Iterable[str] = (),
    master_secret_id: str = "",
    master_login: str = "postgres",
    report: Callable[[str], None] = lambda _message: None,
    ensure: Callable[..., tuple[str, str]] = ensure_archive,
) -> Mapping[str, RunnerInstall]:
    """Both runners at once, by lane. They must end holding the same trust bundle, as on AWS."""

    lanes = [target.lane_id for target in targets]
    if sorted(lanes) != ["competitor", "lakebase"]:
        raise ValueError("Round 5 needs exactly one runner per lane")
    report("Round 5: the runner archive into the bucket")
    archive_object, archive_sha256 = ensure(api, bucket=bucket, prefix=archive_prefix)
    hosts = tuple(require_tls_hosts)
    with ThreadPoolExecutor(max_workers=len(targets)) as pool:
        futures = {
            target.lane_id: pool.submit(
                configure_runner, api, channel, target, bucket=bucket,
                archive_object=archive_object, archive_sha256=archive_sha256,
                expected_harness_sha256=expected_harness_sha256,
                keep_trust_bundle_sha256=keep_trust_bundle_sha256, require_tls_hosts=hosts,
                master_secret_id=master_secret_id, master_login=master_login, report=report)
            for target in targets
        }
        installs = {lane: future.result() for lane, future in futures.items()}
    if len({install.trust_bundle_sha256 for install in installs.values()}) != 1:
        raise RunnerInstallError("Round 5's two runners installed different trust bundles")
    return installs


__all__ = [
    "GATE_REQUEST_BOUND_SECONDS",
    "GCP_RUNNER_ASSETS",
    "GCP_RUNNER_PATH",
    "GUEST_KEY",
    "GUEST_KEY_PART",
    "GUEST_KEY_SEPARATOR",
    "GUEST_NAMESPACE",
    "LANE_RUNNERS",
    "METADATA_KEYS",
    "POOLED_PORT",
    "REQUEST_KEY",
    "RUNNER_REQUEST_BOUND_SECONDS",
    "THROTTLED_POLL_SECONDS",
    "WATCHER_ATTESTATION_BOUND_SECONDS",
    "WATCHER_GCP_KEY",
    "WATCHER_READY_KEY",
    "GcpError",
    "GuestReadBudget",
    "Reply",
    "RunnerChannel",
    "RunnerInstall",
    "RunnerInstallError",
    "RunnerTarget",
    "RunnerTimeoutError",
    "agent_unit_text",
    "archive_object_name",
    "configure_runner",
    "configure_runners",
    "ensure_archive",
    "failure_said",
    "flat_key",
    "gcp_asset_sha256s",
    "gcp_runner_sha256",
    "installed_files",
    "queue_address",
    "run_runner_request",
    "runner_archive",
    "runner_gate",
    "runner_targets",
    "secret_identifier",
    "startup_script",
    "watcher_unit_text",
]
