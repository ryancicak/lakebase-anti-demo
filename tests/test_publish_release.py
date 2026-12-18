"""Use real annotated tags in a temporary repository. GitHub is always a fake."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import yaml

from scripts import publish_release as publisher

ROOT = Path(__file__).resolve().parents[1]
TAG = "v2.10.0"
NOTES = """Changes since the last published release.

## Upgrading
Keep the original installation and follow the documented upgrade.

## How it was verified
- AWS: PASS; ALL GONE. Lifecycle, idle resume and full bar.
- Azure: PASS; ALL GONE. Full bar; Burstable backup checks inconclusive.
- Google Cloud: PASS; ALL GONE. Upgrade, full bar and independent removal check.

## Known limits
Do not count unsupported backups as passes."""


@pytest.fixture
def repo(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for name in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setattr(publisher, "gh", Mock(side_effect=AssertionError("unexpected gh call")))
    git = publisher.git
    git("init", "-q", "-b", "main")
    git("config", "user.name", "Demo")
    git("config", "user.email", "demo@example.com")
    Path("pyproject.toml").write_text('[project]\nversion = "2.10.0"\n')
    Path("frontend").mkdir()
    Path("frontend/package.json").write_text('{"version":"2.10.0"}')
    git("add", "pyproject.toml", "frontend/package.json")
    git("commit", "-qm", "Candidate")
    git("update-ref", "refs/remotes/origin/main", "HEAD")
    return git("rev-parse", "HEAD")


def annotate(commit: str, *, approval: str | None = None, notes: str = NOTES) -> str:
    approval = approval or f"Release approved: {TAG} {commit}"
    Path("notes.md").write_text(f"{approval}\n\n{notes}\n", encoding="utf-8")
    publisher.git("tag", "-a", "--cleanup=verbatim", "-F", "notes.md", TAG, commit)
    return publisher.git("rev-parse", f"refs/tags/{TAG}")


def test_offline_check_reads_the_tag_not_a_newer_checkout(repo):
    tag_object = annotate(repo)
    Path("pyproject.toml").write_text('[project]\nversion = "2.11.0"\n')
    publisher.git("commit", "-qam", "Next release")
    publisher.git("update-ref", "refs/remotes/origin/main", "HEAD")
    assert publisher.check_tag(TAG) == (repo, tag_object, NOTES)
    result = subprocess.run(
        [sys.executable, "-I", str(ROOT / "scripts/publish_release.py"), "--check", TAG],
        check=True,
        capture_output=True,
        text=True,
    )
    assert repo in result.stdout


@pytest.mark.parametrize("tag", ("main", "v1.0", "v01.0.0", "v1.0.0-rc1", "v1.0.0+build", "v*"))
def test_only_plain_stable_versions(tag):
    with pytest.raises(SystemExit, match="stable"):
        publisher.check_tag(tag)


def test_no_lightweight_tag_or_commit_message_fallback(repo):
    publisher.git("tag", TAG, repo)
    with pytest.raises(SystemExit, match="annotated"):
        publisher.check_tag(TAG)


def test_approval_is_bound_to_the_full_sha(repo):
    annotate(repo, approval=f"Release approved: {TAG} {repo[:12]}")
    with pytest.raises(SystemExit, match="full commit SHA"):
        publisher.check_tag(TAG)


@pytest.mark.parametrize("manifest", ("pyproject.toml", "frontend/package.json"))
def test_only_commits_on_main_with_matching_manifests(repo, manifest):
    path = Path(manifest)
    path.write_text(path.read_text().replace("2.10.0", "2.9.0"))
    publisher.git("commit", "-qam", "Wrong version")
    annotate(publisher.git("rev-parse", "HEAD"))
    with pytest.raises(SystemExit, match="origin/main"):
        publisher.check_tag(TAG)
    publisher.git("update-ref", "refs/remotes/origin/main", "HEAD")
    with pytest.raises(SystemExit, match="version manifests"):
        publisher.check_tag(TAG)


@pytest.mark.parametrize(
    "notes",
    [
        "DRAFT\n" + NOTES,
        "> **Draft — not ready to publish.**\n" + NOTES,
        NOTES[NOTES.index("## Upgrading") :],
        NOTES.replace("Changes since the last published release.", "<What changed.>"),
        NOTES.replace("Do not count unsupported backups as passes.", "<Known limits.>"),
        NOTES.replace(
            "Keep the original installation and follow the documented upgrade.",
            "<Commands per edition and any downtime.>",
        ),
        NOTES.replace("AWS: PASS", "AWS: pending"),
        NOTES.replace("Azure: PASS; ALL GONE.", "Azure: PASS."),
        NOTES.replace("Google Cloud:", "Another cloud:"),
        NOTES.replace("Lifecycle, idle resume and full bar.", "pending"),
        NOTES.replace("## Known limits", "- Azure: pending\n\n## Known limits"),
        NOTES.replace("## Upgrading", "## Changes"),
        NOTES.replace("## Known limits", "## Verification"),
        NOTES + "\n- [ ] testing",
        NOTES.replace("Lifecycle, idle resume and full bar.", "<AWS summary>"),
        NOTES + "\n## How it was verified\nNew results.",
    ],
)
def test_incomplete_or_conflicting_cloud_evidence_fails_closed(notes):
    with pytest.raises(SystemExit):
        publisher.check_notes(notes)


def test_notes_can_describe_drafts_without_marking_this_release_as_one():
    publisher.check_notes("Preserves existing draft releases.\n" + NOTES)


@pytest.fixture
def pushed(repo, monkeypatch):
    tag_object = annotate(repo)
    env = {
        "GITHUB_ACTIONS": "true",
        "GITHUB_EVENT_NAME": "push",
        "GITHUB_REF_TYPE": "tag",
        "GITHUB_REF_PROTECTED": "true",
        "GITHUB_REF_NAME": TAG,
        "GITHUB_SHA": repo,
        "PUSH_AFTER": tag_object,
        "GITHUB_ACTOR": "operator",
        "GITHUB_REPOSITORY": "example/demo",
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    ci = {"event": "push", "head_branch": "main", "head_sha": repo, "conclusion": "success"}
    tag = {"type": "tag", "sha": tag_object}
    actor = {"permission": "admin"}
    pages = [[{"tag_name": "v2.9.0", "draft": False, "prerelease": False}]]
    latest = {
        "tag_name": TAG,
        "draft": False,
        "prerelease": False,
        "target_commitish": repo,
        "body": NOTES.replace("\n", "\r\n") + "\r\n",
    }
    replies = {
        "collaborators/operator/permission": actor,
        f"actions/workflows/ci.yml/runs?event=push&branch=main&head_sha={repo}&per_page=1": {
            "workflow_runs": [ci]
        },
        "releases?per_page=100": pages,
        "releases/latest": latest,
        f"git/ref/tags/{TAG}": {"object": tag},
    }
    writes = []

    def fake_gh(command, *args, notes=None):
        if command == "api":
            endpoint = args[0].removeprefix("repos/example/demo/")
            if endpoint.startswith("releases?"):
                assert args[1:] == ("--paginate", "--slurp")
            return json.dumps(replies[endpoint])
        writes.append((command, args, notes))
        return "https://example.com/release"

    monkeypatch.setattr(publisher, "gh", fake_gh)
    return SimpleNamespace(actor=actor, ci=ci, tag=tag, pages=pages, latest=latest, writes=writes)


def test_publishes_the_reviewed_notes_once_and_never_replaces_a_release(repo, pushed):
    publisher.publish()
    assert pushed.writes == [
        (
            "release",
            (
                "create",
                TAG,
                "--repo",
                "example/demo",
                "--verify-tag",
                "--target",
                repo,
                "--title",
                TAG,
                "--latest",
                "--notes-file",
                "-",
            ),
            NOTES,
        )
    ]
    pushed.pages.append([pushed.latest])
    publisher.publish()
    assert len(pushed.writes) == 1


def test_a_protected_push_can_report_the_peeled_commit_in_both_fields(repo, pushed, monkeypatch):
    monkeypatch.setenv("PUSH_AFTER", repo)
    publisher.publish()
    assert len(pushed.writes) == 1


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("GITHUB_EVENT_NAME", "pull_request"),
        ("GITHUB_REF_TYPE", "branch"),
        ("GITHUB_REF_PROTECTED", "false"),
        ("GITHUB_ACTIONS", "false"),
        ("GITHUB_SHA", "a" * 40),
        ("PUSH_AFTER", "b" * 40),
    ],
)
def test_unrelated_event_cannot_publish(pushed, monkeypatch, variable, value):
    monkeypatch.setenv(variable, value)
    with pytest.raises(SystemExit):
        publisher.publish()
    assert not pushed.writes


@pytest.mark.parametrize(
    ("record", "change"),
    [
        ("actor", {"permission": "write"}),
        ("ci", {"conclusion": "failure"}),
        ("ci", {"conclusion": None}),
        ("ci", {"head_sha": "a" * 40}),
        ("ci", {"head_branch": "fix"}),
        ("ci", {"event": "pull_request"}),
        ("tag", {"sha": "b" * 40}),
        ("tag", {"type": "commit"}),
    ],
)
def test_requires_admin_successful_exact_main_ci_and_unchanged_tag(pushed, record, change):
    getattr(pushed, record).update(change)
    with pytest.raises(SystemExit):
        publisher.publish()
    assert not pushed.writes


@pytest.mark.parametrize(
    ("name", "draft", "prerelease"),
    [
        (TAG, True, False),
        (TAG, False, True),
        ("v2.11.0", False, False),
    ],
)
def test_does_not_publish_over_a_draft_prerelease_or_newer_version(pushed, name, draft, prerelease):
    pushed.pages.append([{"tag_name": name, "draft": draft, "prerelease": prerelease}])
    with pytest.raises(SystemExit):
        publisher.publish()
    assert not pushed.writes


def test_a_draft_with_github_temporary_slug_reserves_its_target(pushed):
    pushed.pages.append([dict(pushed.latest, draft=True, tag_name="untagged-example")])
    with pytest.raises(SystemExit, match="draft"):
        publisher.publish()
    assert not pushed.writes


@pytest.mark.parametrize("field", ("target_commitish", "body"))
def test_rerun_requires_the_same_release_and_remote_tag(pushed, field):
    pushed.pages.append([pushed.latest])
    pushed.latest[field] = "different"
    with pytest.raises(SystemExit, match="does not match"):
        publisher.publish()
    pushed.tag["sha"] = "a" * 40
    with pytest.raises(SystemExit, match="remote tag changed"):
        publisher.publish()
    assert not pushed.writes


def test_unexpected_latest_fails_verification_without_a_second_write(pushed):
    pushed.latest["tag_name"] = "v2.9.0"
    with pytest.raises(SystemExit, match="does not match"):
        publisher.publish()
    assert len(pushed.writes) == 1


def test_only_new_version_tags_run_the_publisher_from_main():
    path = ROOT / ".github/workflows/release.yml"
    workflow = yaml.load(path.read_text(), Loader=yaml.BaseLoader)
    assert workflow["on"] == {"push": {"tags": ["v[0-9]+.[0-9]+.[0-9]+"]}}
    job = workflow["jobs"]["publish"]
    assert job["if"] == "github.event.created && !github.event.deleted && !github.event.forced"
    assert job["permissions"] == {"actions": "read", "contents": "write"}
    checkout, publish = job["steps"]
    assert checkout["with"]["ref"] == "refs/heads/main"
    assert checkout["with"]["persist-credentials"] == "false"
    assert checkout["with"]["fetch-depth"] == "0"
    assert publish["run"] == "python3 -I scripts/publish_release.py --publish"
