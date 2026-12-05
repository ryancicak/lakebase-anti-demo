"""Round 4's synced table as the legacy ``/api/2.0/database`` API showed it, from the Postgres API.

The shared Round 4 code reads Lakebase's synced table through two endpoints and validates both:
the Postgres API (``/api/2.0/postgres/synced_tables/<catalog.schema.table>``) and the legacy
Database API (``/api/2.0/database/synced_tables/<id>``). On a GCP workspace the legacy family is
retired; every call answers "The Lakebase Database API is deprecated. Use the Postgres APIs
instead" (the first live install, 2026-11-09). The validators and the arm-time reads keep their
legacy vocabulary on every cloud, so the GCP edition hands them this translation of the Postgres
payload instead of a second read.

What the Postgres payload cannot say, the caller supplies: the legacy view's
``effective_database_project_id`` and ``effective_database_branch_id`` are the Lakebase project's
and branch's UIDs, which the shared code already reads and validates beside the synced table. The
translation never invents a value: a field the Postgres payload lacks is absent from the view, and
the validators treat absence as they always did.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

#: The Postgres state in which Managed Sync is applying commits continuously (the same name on
#: both APIs).
CONTINUOUS_UPDATE_STATE = "SYNCED_TABLE_ONLINE_CONTINUOUS_UPDATE"
#: The two failed states (the same names on both APIs), in which the legacy API reports the sync
#: position as ``failed_status``. They are `model_score_live.SYNCED_TABLE_FAILED_STATES`, spelled
#: out here because that module imports this one; tests/test_gcp_synced_table.py holds them equal.
FAILED_STATES = frozenset({"SYNCED_TABLE_OFFLINE_FAILED", "SYNCED_TABLE_ONLINE_PIPELINE_FAILED"})
#: The spec fields a GCP workspace's GET returns flattened into ``status`` instead of a ``spec``.
FLATTENED_SPEC_FIELDS = (
    "source_table_full_name", "primary_key_columns", "scheduling_policy", "postgres_database",
    "branch",
)


def _mapping(value: object) -> dict[str, Any]:
    return dict(value) if isinstance(value, Mapping) else {}


def legacy_status(status: Mapping[str, Any]) -> dict[str, Any]:
    """The legacy ``data_synchronization_status`` built from a Postgres ``status``.

    Postgres                                 Legacy
    detailed_state                           detailed_state
    pipeline_id                              pipeline_id
    message                                  message
    last_sync.sync_start_time                last_sync.sync_start_timestamp
    last_sync.sync_end_time                  last_sync.sync_end_timestamp
    last_sync.delta_table_sync_info          last_sync.delta_table_sync_info
      .delta_commit_version                    .delta_commit_version
      .delta_commit_time                       .delta_commit_timestamp
    last_processed_commit_version            <position>.last_processed_commit_version
      (else last_sync.delta_table_sync_info.delta_commit_version, the last commit applied)
    last_sync_time (else the sync end/start) <position>.timestamp
    ongoing_sync_progress                    continuous_update_status.initial_pipeline_sync_progress
    provisioning_phase + ongoing_sync_progress  provisioning_status.initial_pipeline_sync_progress

    In the two failed states (``FAILED_STATES``) ``<position>`` is ``failed_status``, each of its
    two fields present only when the payload carries it, and there is no
    ``continuous_update_status``: that is how the legacy API reports a failed table. In every other
    state ``<position>`` is ``continuous_update_status``, which exists once a commit version has
    been processed or the state is the continuous update.
    """

    legacy: dict[str, Any] = {}
    for key in ("detailed_state", "pipeline_id", "message"):
        if status.get(key) is not None:
            legacy[key] = status[key]
    last_sync = _mapping(status.get("last_sync"))
    if last_sync:
        legacy_last: dict[str, Any] = {}
        if last_sync.get("sync_start_time") is not None:
            legacy_last["sync_start_timestamp"] = last_sync["sync_start_time"]
        if last_sync.get("sync_end_time") is not None:
            legacy_last["sync_end_timestamp"] = last_sync["sync_end_time"]
        delta = _mapping(last_sync.get("delta_table_sync_info"))
        if delta:
            legacy_delta: dict[str, Any] = {}
            if delta.get("delta_commit_version") is not None:
                legacy_delta["delta_commit_version"] = delta["delta_commit_version"]
            if delta.get("delta_commit_time") is not None:
                legacy_delta["delta_commit_timestamp"] = delta["delta_commit_time"]
            legacy_last["delta_table_sync_info"] = legacy_delta
        legacy["last_sync"] = legacy_last
    processed = status.get("last_processed_commit_version")
    if processed is None:
        # The live GET on GCP (2026-11-10) carried no last_processed_commit_version; the last
        # commit the sync applied is last_sync.delta_table_sync_info.delta_commit_version, which
        # is what the legacy field meant, and what the installer's position check reads beside it.
        processed = _mapping(last_sync.get("delta_table_sync_info")).get("delta_commit_version")
    timestamp = (
        status.get("last_sync_time")
        or last_sync.get("sync_end_time")
        or last_sync.get("sync_start_time")
    )
    state = str(status.get("detailed_state") or "")
    progress = _mapping(status.get("ongoing_sync_progress"))
    if state in FAILED_STATES:
        # Measured 2026-12-04 on both editions, the pipeline stopped (IDLE, newest update
        # CANCELED) and the table SYNCED_TABLE_ONLINE_PIPELINE_FAILED: the legacy API (AWS) gave the
        # position as failed_status and no continuous_update_status; the Postgres API (GCP) carried
        # neither block, only last_sync. A continuous block here made a stopped table read as one
        # still reporting a continuous update, so a stop could never be proven deliberate on GCP.
        failed: dict[str, Any] = {}
        if processed is not None:
            failed["last_processed_commit_version"] = processed
        if timestamp is not None:
            failed["timestamp"] = timestamp
        if failed:
            legacy["failed_status"] = failed
    elif processed is not None or state == CONTINUOUS_UPDATE_STATE:
        continuous: dict[str, Any] = {}
        if processed is not None:
            continuous["last_processed_commit_version"] = processed
        if timestamp is not None:
            continuous["timestamp"] = timestamp
        if progress:
            continuous["initial_pipeline_sync_progress"] = progress
        legacy["continuous_update_status"] = continuous
    phase = status.get("provisioning_phase")
    if phase is not None:
        legacy["provisioning_status"] = {
            "initial_pipeline_sync_progress": {**progress, "provisioning_phase": phase}
        }
    return legacy


def legacy_view(
    postgres_payload: Mapping[str, Any],
    names: Mapping[str, str],
    *,
    project_uid: str | None = None,
    branch_uid: str | None = None,
) -> dict[str, Any]:
    """The legacy ``/database`` synced table that the Postgres payload describes.

    ``names`` is the shared Round 4 naming (``_round4_names``) or any mapping with
    ``synced_table_id``; the payload's own ``synced_table_id`` wins when present. The project and
    branch UIDs are the caller's, read from the Lakebase project and branch as the shared code does
    (the Postgres payload names the project, not its UID); left out, the identity fields are absent
    and a validator that needs them refuses, as it would an empty legacy payload.
    """

    payload = _mapping(postgres_payload)
    status = _mapping(payload.get("status"))
    spec = _mapping(payload.get("spec"))
    if not spec:
        # The live GET on GCP (2026-11-10, run 3) returned no ``spec`` at all: the spec's fields
        # came back flattened into ``status`` (branch, postgres_database, primary_key_columns,
        # scheduling_policy, source_table_full_name). The legacy view's ``spec`` is built from
        # them; the fields the GET never echoes (new_pipeline_spec,
        # create_database_objects_if_missing, existing_pipeline_id) stay absent, which the
        # validators tolerate.
        spec = {key: status[key] for key in FLATTENED_SPEC_FIELDS if status.get(key) is not None}
    view: dict[str, Any] = {
        "name": str(payload.get("synced_table_id") or names.get("synced_table_id") or ""),
        "spec": spec,
        "data_synchronization_status": legacy_status(status),
    }
    if project_uid is not None:
        view["effective_database_project_id"] = project_uid
    if branch_uid is not None:
        view["effective_database_branch_id"] = branch_uid
    database = spec.get("postgres_database") or status.get("postgres_database")
    if database:
        view["effective_logical_database_name"] = database
    provisioning = status.get("unity_catalog_provisioning_state")
    if provisioning is not None:
        view["unity_catalog_provisioning_state"] = provisioning
    return view


__all__ = ["CONTINUOUS_UPDATE_STATE", "FAILED_STATES", "legacy_status", "legacy_view"]
