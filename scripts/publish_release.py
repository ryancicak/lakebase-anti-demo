"""Publish a maintainer's approved tag, never infer live qualification from CI.

The annotation carries the public notes so writing them after the cloud runs
doesn't change the commit. See docs/RELEASING.md for the sign-off format.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import tomllib
from typing import NamedTuple

VERSION = re.compile(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")


class Approval(NamedTuple):
    commit: str
    tag_object: str
    notes: str


def git(*args: str) -> str:
    return subprocess.check_output(["git", *args], text=True).rstrip("\n")


def gh(*args: str, notes: str | None = None) -> str:
    return subprocess.run(
        ["gh", *args], input=notes, stdout=subprocess.PIPE, text=True, check=True
    ).stdout


def check_notes(notes: str) -> None:
    unfinished = r"^[ >#*_-]*draft\b|\b(TBD|TODO)\b|\[ \]|(?:^|ALL GONE\. )<[^>\n]+>\s*$"
    if re.search(unfinished, notes, re.IGNORECASE | re.MULTILINE):
        raise SystemExit(
            "Release notes still contain a draft marker, placeholder or unchecked item"
        )
    intro, *blocks = re.split(r"^## ", notes, flags=re.MULTILINE)
    if not intro.strip():
        raise SystemExit("Describe the changes since the last published release")
    sections = {}
    for section in blocks:
        title, _, body = section.partition("\n")
        sections.setdefault(title.strip(), []).append(body.strip())
    for heading in ("Upgrading", "How it was verified", "Known limits"):
        bodies = sections.get(heading, [])
        if len(bodies) != 1 or not bodies[0]:
            raise SystemExit(f"Missing or ambiguous release notes section: {heading}")

    verification = sections["How it was verified"][0]
    for cloud in ("AWS", "Azure", "Google Cloud"):
        rows = [
            line.strip()
            for line in verification.splitlines()
            if line.strip().startswith(f"- {cloud}:")
        ]
        prefix = f"- {cloud}: PASS; ALL GONE. "
        if len(rows) != 1 or not rows[0].startswith(prefix):
            raise SystemExit(f"Missing or ambiguous {cloud} approval and removal summary")
        summary = rows[0].removeprefix(prefix).strip()
        if not summary or re.match(r"(pending|unverified|not run)\b", summary, re.IGNORECASE):
            raise SystemExit(f"Missing final {cloud} results")


def check_tag(tag: str) -> Approval:
    """Offline check before push, repeated on the exact tag fetched by Actions."""
    if not VERSION.fullmatch(tag):
        raise SystemExit("Expected a stable vMAJOR.MINOR.PATCH tag")

    # contents:body excludes a tag signature. A lightweight tag has no tag name
    # or dereferenced object; never fall back to the commit message for notes.
    fmt = "%(tag)%00%(*objecttype)%00%(*objectname)%00%(objectname)%00"
    fmt += "%(contents:subject)%00%(contents:body)"
    fields = git("tag", "--list", f"--format={fmt}", tag).split("\0")
    if len(fields) != 6 or fields[:2] != [tag, "commit"]:
        raise SystemExit("Expected an annotated tag pointing directly to a commit")
    _, _, commit, tag_object, subject, notes = fields
    if subject != f"Release approved: {tag} {commit}":
        raise SystemExit("The approval must name this version and its full commit SHA")
    check_notes(notes)

    ancestry = ["git", "merge-base", "--is-ancestor", commit, "refs/remotes/origin/main"]
    if subprocess.run(ancestry).returncode:
        raise SystemExit("The tagged commit is not on origin/main")
    backend = tomllib.loads(git("show", f"{commit}:pyproject.toml"))["project"]["version"]
    frontend = json.loads(git("show", f"{commit}:frontend/package.json"))["version"]
    if not backend == frontend == tag[1:]:
        raise SystemExit("The tag must match both version manifests at the tested commit")
    return Approval(commit, tag_object, notes)


def verify_release(release: dict, tag: str, approval: Approval) -> None:
    if release["draft"] or release["prerelease"]:
        raise SystemExit("Existing draft or prerelease: review it manually")
    if (
        release["tag_name"] != tag
        or release["target_commitish"] != approval.commit
        or release["body"].replace("\r\n", "\n").rstrip("\n") != approval.notes
    ):
        raise SystemExit("GitHub release does not match the approved version, commit and notes")


def needs_release(tag: str, approval: Approval, pages: list[list[dict]]) -> bool:
    """Never replace a maintainer's work or move Latest backwards."""
    current = tuple(map(int, tag[1:].split(".")))
    newer = None
    for page in pages:
        for release in page:
            name = release["tag_name"]
            # Editing a draft before its tag exists can give it an untagged-* slug.
            if name == tag or (release["draft"] and release["target_commitish"] == approval.commit):
                verify_release(release, tag, approval)
                return False
            if release["draft"] or release["prerelease"]:
                continue
            if VERSION.fullmatch(name) and tuple(map(int, name[1:].split("."))) > current:
                newer = name
    if newer:
        raise SystemExit(f"Refusing to supersede newer release {newer}")
    return True


def verify_remote_tag(base: str, tag: str, approval: Approval) -> None:
    remote = json.loads(gh("api", f"{base}/git/ref/tags/{tag}"))["object"]
    if remote["type"] != "tag" or remote["sha"] != approval.tag_object:
        raise SystemExit("The remote tag changed; inspect the tag and release before retrying")


def publish() -> None:
    if (
        os.getenv("GITHUB_ACTIONS") != "true"
        or os.getenv("GITHUB_EVENT_NAME") != "push"
        or os.getenv("GITHUB_REF_TYPE") != "tag"
    ):
        raise SystemExit("Publishing is only available on a GitHub Actions tag push")

    # A push event can identify only the peeled commit. The GitHub release API
    # cannot atomically compare an annotation's ID and publish, so prevent tag
    # updates and deletions with the repository ruleset described in RELEASING.
    if os.getenv("GITHUB_REF_PROTECTED") != "true":
        raise SystemExit("Protect version tags against updates and deletion before publishing")
    repo = os.environ["GITHUB_REPOSITORY"]
    tag = os.environ["GITHUB_REF_NAME"]
    approval = check_tag(tag)
    commit = approval.commit
    if not {os.environ["GITHUB_SHA"], os.environ["PUSH_AFTER"]} <= {commit, approval.tag_object}:
        raise SystemExit("The fetched tag does not match the triggering push")

    base = f"repos/{repo}"
    actor = os.environ["GITHUB_ACTOR"]
    permission = json.loads(gh("api", f"{base}/collaborators/{actor}/permission"))
    if permission["permission"] != "admin":
        raise SystemExit("A repository admin must push the approved tag")

    # Only a completed main run on the actual commit counts, not a PR's test
    # merge, a different commit with the same tree, or CI triggered by the tag.
    runs = json.loads(
        gh(
            "api",
            f"{base}/actions/workflows/ci.yml/runs"
            f"?event=push&branch=main&head_sha={commit}&per_page=1",
        )
    )["workflow_runs"]
    expected = {"event": "push", "head_branch": "main", "head_sha": commit, "conclusion": "success"}
    if not runs or not expected.items() <= runs[0].items():
        raise SystemExit("The latest main CI run on the approved commit must pass")

    pages = json.loads(gh("api", f"{base}/releases?per_page=100", "--paginate", "--slurp"))
    # --verify-tag checks existence only. Verify the object even on a rerun.
    verify_remote_tag(base, tag, approval)
    if not needs_release(tag, approval, pages):
        print(f"{tag} already published; leaving it unchanged")
        return

    flags = ["--repo", repo, "--verify-tag", "--target", commit, "--title", tag, "--latest"]
    url = gh("release", "create", tag, *flags, "--notes-file", "-", notes=approval.notes)
    verify_remote_tag(base, tag, approval)
    verify_release(json.loads(gh("api", f"{base}/releases/latest")), tag, approval)
    print(url.strip())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", metavar="TAG", help="check a local annotated tag offline")
    mode.add_argument("--publish", action="store_true", help="Actions only")
    args = parser.parse_args()
    if args.publish:
        publish()
    else:
        print(f"{args.check} passed offline checks for {check_tag(args.check).commit}")
