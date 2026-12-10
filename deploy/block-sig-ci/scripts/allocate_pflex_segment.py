#!/usr/bin/env python3
"""Start allocate-pflex-segment for every csi.yaml a merge request ADDS, and wait for the runs.

The `block` sig's CI step. block deploys its csi operator to a cluster by adding
`sites/<site>/<env>/mces/<mce>/<cluster>/csi/csi.yaml` (a hosted cluster) or
`sites/<site>/<env>/mces/<mce>/in-cluster/csi/csi.yaml` (the MCE itself), always on a
feature branch, through a merge request. For each such file the branch adds compared with the
merge request's target branch:

  1. PRE-CHECK in the Segments Manager (public GET, no token): if the cluster is already
     attached to the array csi.yaml names AND the workflow's last run for it did not fail,
     there is nothing to do — no run is started.
  2. Otherwise START the workflow:
       POST /workflows/segment-lifecycle/allocate-pflex-segment
            {"csi_path": "<the file>", "branch": "<this branch>"}
     A run already going for that cluster (409) is adopted: its id is deterministic.
  3. POLL every run at once (GET /workflows/runs/{id}) until each closes or the deadline.

The job FAILS when any run fails, is refused (422; 423 while the cluster's
release-pflex-segment runs), or is still running at the deadline —
after every run's outcome is printed. A UPI cluster's csi.yaml is logged and ignored
(allocate-pflex-segment serves hosted clusters and MCEs only).

The pre-check is an optimisation, never a judge: whenever it cannot PROVE the cluster is
done (the Segments Manager or the runs API unreadable, csi.yaml not understood, the
cluster on no array or on another one) the workflow is started and gives the real answer.

Stdlib only (no pip in the air-gap), Python 3.10+. Configuration, from the environment:
  WORKFLOWS_API_URL       workflows-orchestrator-api base URL               (required)
  SEGMENTS_MANAGER_URL    Segments Manager base URL, for the pre-check      (required)
  CI_MERGE_REQUEST_SOURCE_BRANCH_NAME   the branch the workflow reads csi.yaml on (set by
                          GitLab in a merge-request pipeline and its children; else
                          CI_COMMIT_BRANCH, for a branch pipeline or a run by hand)
  CI_MERGE_REQUEST_TARGET_BRANCH_NAME   what "added" is measured against (else
                          CI_DEFAULT_BRANCH, else `main`)
  PFLEX_TIMEOUT_SECONDS   how long to wait for the runs, default 1800
  PFLEX_POLL_SECONDS      seconds between status reads, default 10
  PFLEX_CI_TLS_VERIFY     `true` to verify TLS (off by default, as the air-gap's Routes)
Files may also be given as arguments, to run it by hand on chosen csi.yaml paths.
"""

from __future__ import annotations

import json
import os
import re
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

START_PATH = "/workflows/segment-lifecycle/allocate-pflex-segment"
RUNS_PATH = "/workflows/runs/"
LAYER2_PATH = "/api/layer2-segments"
VENDOR = "PowerFlex"
CLUSTER_PREFIX = "ocp4-"
IN_CLUSTER = "in-cluster"
WORKFLOW_ID_PREFIX = "allocate-pflex-segment-"

# The two shapes the workflow serves, and the one it refuses by name (UPI).
CSI_FILE_RE = re.compile(r"^sites/[^/]+/[^/]+/mces/(?P<mce>[^/]+)/(?P<folder>[^/]+)/csi/csi\.yaml$")
UPI_CSI_FILE_RE = re.compile(r"^sites/[^/]+/[^/]+/upi/[^/]+/csi/csi\.yaml$")
# The top-level key, at column 0, as the workflow reads it (its YAML parse is the judge).
EXTRA_VALUES_RE = re.compile(r"^extraValuesFile[ \t]*:(?P<value>.*)$", re.MULTILINE)
# `values-<storage-name>.yaml`: the workflow's own rule (activities/cluster_lifecycle/csi_folder.py).
VALUES_FILE_RE = re.compile(r"^values-(?P<storage_name>[A-Za-z0-9][A-Za-z0-9_.-]{0,99})\.yaml$")

TERMINAL_FAILURES = ("FAILED", "CANCELED", "TERMINATED", "TIMED_OUT")
HTTP_TIMEOUT_SECONDS = 30
# No answer at all (0), or a router / gateway between us and the API failing.
RETRYABLE_START_STATUSES = (0, 502, 503, 504)
START_ATTEMPTS = 6
START_BACKOFF_CAP_SECONDS = 30.0
MAX_DETAIL_CHARS = 500


def log(message: str = "") -> None:
    print(message, flush=True)


def bounded(text: object) -> str:
    shown = text if isinstance(text, str) else json.dumps(text, default=str)
    return shown if len(shown) <= MAX_DETAIL_CHARS else shown[:MAX_DETAIL_CHARS] + f"… ({len(shown)} chars)"


# --- which files ----------------------------------------------------------------


def git(*args: str) -> str:
    result = subprocess.run(["git", *args], capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {bounded(result.stderr.strip())}")
    return result.stdout


def added_files(default_branch: str) -> list[str]:
    """Files this branch ADDS compared with the default branch, as of their merge base.

    Three-dot: only what the branch did since it left the default branch, never what the
    default branch did since. `--no-renames`: a csi folder moved to another cluster is new
    to that cluster. A shallow clone has no merge base, so it is deepened first. In a
    merged-results pipeline HEAD is the merge commit of the branch onto the target, and the
    merge base is then the target as it was: the diff is still exactly the branch's.
    """
    git("fetch", "--no-tags", "origin", f"+refs/heads/{default_branch}:refs/remotes/origin/{default_branch}")
    if git("rev-parse", "--is-shallow-repository").strip() == "true":
        git("fetch", "--no-tags", "--unshallow", "origin")
    return git(
        "diff", "--name-only", "--no-renames", "--diff-filter=A", f"origin/{default_branch}...HEAD"
    ).splitlines()


@dataclass
class Target:
    """One csi.yaml to act on, and what the pre-check decided."""

    path: str
    cluster: str  # the day2 folder name without `ocp4-`: the workflow id's part
    storage_name: str | None = None
    action: str = "start"  # start | adopt | skip
    reason: str = ""

    @property
    def sm_cluster(self) -> str:
        """The name the Segments Manager knows the cluster by (every one carries `ocp4-`)."""
        return CLUSTER_PREFIX + self.cluster

    @property
    def workflow_id(self) -> str:
        return WORKFLOW_ID_PREFIX + self.cluster


def cluster_of(path: str) -> str | None:
    """The cluster a csi.yaml path deploys to, without `ocp4-`; None for any other path.

    A hosted cluster is its own folder, an MCE's `in-cluster` folder is the MCE; the
    prefix is dropped as the workflow drops it (shared/day2_paths.segments_manager_name).
    """
    match = CSI_FILE_RE.fullmatch(path)
    if match is None:
        return None
    folder = match.group("mce") if match.group("folder") == IN_CLUSTER else match.group("folder")
    if folder.startswith(CLUSTER_PREFIX) and len(folder) > len(CLUSTER_PREFIX):
        return folder[len(CLUSTER_PREFIX):]
    return folder


def select(paths: list[str]) -> list[Target]:
    """The csi.yaml files to act on, in order; UPI ones are logged and dropped."""
    targets = []
    for path in sorted(set(paths)):
        if UPI_CSI_FILE_RE.fullmatch(path):
            log(f"{path}: ignored — a UPI cluster's csi folder; allocate-pflex-segment serves hosted clusters and MCEs only")
            continue
        cluster = cluster_of(path)
        if cluster is not None:
            targets.append(Target(path=path, cluster=cluster))
    return targets


def storage_name_from(text: str) -> str | None:
    """The array csi.yaml names (`extraValuesFile: …/values-<storage-name>.yaml`), or None when unsure.

    A line read, not a YAML parse: anything but ONE plain top-level value is "unsure",
    and unsure only means the workflow is started and reads it properly.
    """
    matches = EXTRA_VALUES_RE.findall(text)
    if len(matches) != 1:
        return None
    value = matches[0].strip()
    if value[:1] in ("'", '"'):
        quote = value[0]
        end = value.find(quote, 1)
        if end < 0 or value[end + 1:].strip()[:1] not in ("", "#"):
            return None
        value = value[1:end]
    else:
        value = re.split(r"\s+#", value, maxsplit=1)[0].strip()
    if not value or any(ch in value for ch in "{}[]&*!|>"):
        return None
    match = VALUES_FILE_RE.fullmatch(value.rsplit("/", 1)[-1])
    return match.group("storage_name") if match else None


# --- HTTP -------------------------------------------------------------------------


class Api:
    """A JSON client; every failure to get an answer at all is status 0."""

    def __init__(self, base_url: str, *, verify_tls: bool) -> None:
        self.base_url = base_url.rstrip("/")
        self.context = ssl.create_default_context() if verify_tls else ssl._create_unverified_context()

    def request(self, method: str, path: str, body: dict | None = None) -> tuple[int, object]:
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(
            self.base_url + path, data=data, method=method,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_SECONDS, context=self.context) as resp:
                raw = resp.read()
                status = resp.status
        except urllib.error.HTTPError as err:
            raw, status = err.read(), err.code
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as exc:
            return 0, {"detail": f"no answer: {exc}"}
        try:
            return status, json.loads(raw or b"{}")
        except ValueError:
            return status, {"detail": raw.decode(errors="replace")}


def detail(body: object) -> str:
    return bounded(body.get("detail", body) if isinstance(body, dict) else body)


# --- the pre-check -----------------------------------------------------------------


def arrays_holding(segments_manager: Api, sm_cluster: str) -> list[str] | None:
    """The PowerFlex arrays the cluster is attached to, or None when that cannot be read."""
    query = urllib.parse.urlencode({"cluster_name": sm_cluster, "vendor": VENDOR})
    status, body = segments_manager.request("GET", f"{LAYER2_PATH}?{query}")
    if status != 200 or not isinstance(body, list):
        log(f"  Segments Manager unreadable ({status or 'no answer'}): {detail(body)}")
        return None
    return sorted(
        array.get("storage_name")
        for array in body
        if isinstance(array, dict)
        and any(isinstance(c, dict) and c.get("cluster_name") == sm_cluster for c in array.get("clusters") or [])
    )


def last_run_status(workflows: Api, workflow_id: str) -> str | None:
    """The status of the cluster's newest run; `NONE` when there is none on record; None when unreadable.

    Here a 404 means "no run on record" (never run, or aged out of retention). In the
    poll loop it means "not visible yet" instead — kept apart on purpose.
    """
    status, body = workflows.request("GET", RUNS_PATH + urllib.parse.quote(workflow_id))
    if status == 404:
        return "NONE"
    if status == 200 and isinstance(body, dict) and isinstance(body.get("status"), str):
        return body["status"]
    log(f"  runs API unreadable ({status or 'no answer'}): {detail(body)}")
    return None


def precheck(target: Target, segments_manager: Api, workflows: Api) -> None:
    """Decide start / adopt / skip for one target; skip ONLY on proof (fail open)."""
    if target.storage_name is None:
        target.action, target.reason = "start", "csi.yaml names no array this check can read; the workflow judges it"
        return
    holding = arrays_holding(segments_manager, target.sm_cluster)
    if holding is None:
        target.action, target.reason = "start", "the Segments Manager could not be read; the workflow decides"
        return
    if target.storage_name not in holding:
        if holding:
            target.reason = (
                f"{target.sm_cluster} is attached to {', '.join(holding)}, not {target.storage_name}; "
                "the workflow reports it"
            )
        else:
            target.reason = f"{target.sm_cluster} is on no {VENDOR} array yet"
        target.action = "start"
        return
    run = last_run_status(workflows, target.workflow_id)
    on = f"already on {target.storage_name}"
    if run in ("NONE", "COMPLETED"):
        target.action = "skip"
        target.reason = f"{on}, " + ("no run on record" if run == "NONE" else "its last run COMPLETED")
    elif run == "RUNNING":
        target.action, target.reason = "adopt", f"{on}, a run is in flight — waiting for it"
    elif run in TERMINAL_FAILURES:
        target.action, target.reason = "start", f"{on}, but its last run {run} — starting it again"
    else:
        target.action, target.reason = "start", f"{on}, its last run's status unreadable ({run}) — starting it"


# --- start and poll -----------------------------------------------------------------


def start(workflows: Api, target: Target, branch: str) -> str | None:
    """Start the run and return its workflow id, or None with the refusal logged.

    A lost answer is retried: the id is deterministic, so a start that did land answers
    409 on the retry and is adopted — never a second run.
    """
    attempt, status, body = 0, 0, {}
    while True:
        attempt += 1
        status, body = workflows.request("POST", START_PATH, {"csi_path": target.path, "branch": branch})
        if status not in RETRYABLE_START_STATUSES or attempt >= START_ATTEMPTS:
            break
        log(f"  start attempt {attempt} got {status or 'no answer'}: {detail(body)} — retrying")
        time.sleep(min(2.0 ** attempt, START_BACKOFF_CAP_SECONDS))
    if status == 202 and isinstance(body, dict) and body.get("workflow_id"):
        log(f"  started {body['workflow_id']} (run {body.get('run_id', '?')})")
        return body["workflow_id"]
    if status == 409:
        log(f"  a run is already going: {target.workflow_id} — waiting for it")
        return target.workflow_id
    target.reason = f"start refused ({status or 'no answer'}): {detail(body)}"
    log(f"  {target.reason}")
    return None


@dataclass
class Outcome:
    status: str = "RUNNING"
    phase: str | None = None
    result: dict = field(default_factory=dict)
    error: str | None = None


def poll(workflows: Api, workflow_ids: dict[str, str], timeout: float, interval: float) -> dict[str, Outcome]:
    """Every run's outcome, read together until each closed or the deadline passed.

    `workflow_ids` maps a run's id to the label its log lines carry. A 404 here is a run
    the server does not show yet: polled again, never taken as an outcome.
    """
    outcomes = {workflow_id: Outcome() for workflow_id in workflow_ids}
    deadline = time.monotonic() + timeout
    while True:
        for workflow_id, outcome in outcomes.items():
            if outcome.status != "RUNNING":
                continue
            label = workflow_ids[workflow_id]
            status, body = workflows.request("GET", RUNS_PATH + urllib.parse.quote(workflow_id))
            if status != 200 or not isinstance(body, dict):
                if status != 404:
                    log(f"[{label}] status read failed ({status or 'no answer'}): {detail(body)} — retrying")
                continue
            phase = (body.get("progress") or {}).get("phase")
            if phase and phase != outcome.phase:
                outcome.phase = phase
                log(f"[{label}] phase: {phase}")
            run_status = body.get("status")
            if run_status == "COMPLETED":
                outcome.status, outcome.result = run_status, body.get("result") or {}
            elif run_status in TERMINAL_FAILURES:
                outcome.status, outcome.error = run_status, bounded(body.get("error") or "no error reported")
        if all(o.status != "RUNNING" for o in outcomes.values()):
            return outcomes
        if time.monotonic() >= deadline:
            for outcome in outcomes.values():
                if outcome.status == "RUNNING":
                    outcome.error = f"still RUNNING after {int(timeout)}s (it goes on; a later pipeline waits for it)"
            return outcomes
        time.sleep(interval)


def describe_result(result: dict) -> list[str]:
    lines = [f"storage array {result.get('storage_name')}, cluster_seg {result.get('cluster_seg')}"]
    for segment in result.get("segments") or []:
        if isinstance(segment, dict):
            lines.append(f"  vlan {segment.get('vlan_id')}: {segment.get('segment')}")
    if result.get("changed"):
        lines.append(f"{result.get('values_path')} written, commit {result.get('commit_sha')}")
    else:
        lines.append(f"{result.get('values_path')} already held these values: nothing pushed")
    lines.extend(f"WARNING: {warning}" for warning in result.get("warnings") or [])
    return lines


# --- main -------------------------------------------------------------------------------


def main(argv: list[str] | None = None, env: dict[str, str] | None = None) -> int:
    env = dict(os.environ) if env is None else env
    files = list(sys.argv[1:] if argv is None else argv)
    workflows_url = env.get("WORKFLOWS_API_URL", "").strip()
    segments_manager_url = env.get("SEGMENTS_MANAGER_URL", "").strip()
    # A merge-request pipeline (and the tenant child it starts) has no CI_COMMIT_BRANCH: the
    # branch is the merge request's source, and "added" is measured against its target.
    branch = (env.get("CI_MERGE_REQUEST_SOURCE_BRANCH_NAME", "").strip()
              or env.get("CI_COMMIT_BRANCH", "").strip())
    project_default = env.get("CI_DEFAULT_BRANCH", "").strip() or "main"
    default_branch = env.get("CI_MERGE_REQUEST_TARGET_BRANCH_NAME", "").strip() or project_default
    missing = [
        name for name, value in (
            ("WORKFLOWS_API_URL", workflows_url), ("SEGMENTS_MANAGER_URL", segments_manager_url),
            ("CI_MERGE_REQUEST_SOURCE_BRANCH_NAME (or CI_COMMIT_BRANCH)", branch),
        ) if not value
    ]
    if missing:
        log(f"ERROR: {', '.join(missing)} not set (the URLs are CI/CD variables of the project, the branch is GitLab's)")
        return 1
    # A fork's merge-request pipeline runs in the fork (CI_PROJECT_ID is the source there), so
    # the source is compared with the merge request's own project, the target.
    source_project = env.get("CI_MERGE_REQUEST_SOURCE_PROJECT_ID", "").strip()
    target_project = env.get("CI_MERGE_REQUEST_PROJECT_ID", "").strip()
    if source_project and target_project and source_project != target_project:
        log(f"ERROR: the merge request comes from a fork; the workflow reads csi.yaml on {branch} in THIS repo,"
            " so push the branch here and open the merge request from it")
        return 1
    if branch in (default_branch, project_default):
        log(f"ERROR: refusing to run on {branch}: the workflow reads csi.yaml on a feature branch")
        return 1
    try:
        timeout = float(env.get("PFLEX_TIMEOUT_SECONDS") or 1800)
        interval = float(env.get("PFLEX_POLL_SECONDS") or 10)
    except ValueError:
        log("ERROR: PFLEX_TIMEOUT_SECONDS / PFLEX_POLL_SECONDS must be numbers")
        return 1
    verify_tls = env.get("PFLEX_CI_TLS_VERIFY", "").strip().lower() == "true"
    workflows = Api(workflows_url, verify_tls=verify_tls)
    segments_manager = Api(segments_manager_url, verify_tls=verify_tls)

    if not files:
        try:
            files = added_files(default_branch)
        except RuntimeError as exc:
            log(f"ERROR: could not list what this branch adds: {exc}")
            return 1
    targets = select(files)
    if not targets:
        log(f"No hosted cluster's or MCE's csi.yaml added on {branch} compared with {default_branch}: nothing to allocate.")
        return 0

    log(f"{len(targets)} csi.yaml added on {branch} compared with {default_branch}:")
    started: dict[str, str] = {}
    by_id: dict[str, Target] = {}
    refused: list[Target] = []
    for target in targets:
        log(f"{target.path}  (cluster {target.sm_cluster})")
        try:
            target.storage_name = storage_name_from(Path(target.path).read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError) as exc:
            log(f"  could not read it here ({exc}); the workflow reads it on {branch}")
        precheck(target, segments_manager, workflows)
        log(f"  {target.action}: {target.reason}")
        if target.action == "skip":
            continue
        if target.workflow_id in by_id:  # two files of one cluster: one run, waited for once
            target.action, target.reason = "adopt", f"the same run as {by_id[target.workflow_id].path}"
            continue
        workflow_id = target.workflow_id if target.action == "adopt" else start(workflows, target, branch)
        if workflow_id is None:
            refused.append(target)
            continue
        started[workflow_id] = target.sm_cluster
        by_id[workflow_id] = target

    outcomes = poll(workflows, started, timeout, interval) if started else {}

    log()
    log("Summary:")
    failed = len(refused)
    for target in targets:
        outcome = outcomes.get(target.workflow_id)
        if target.action == "skip":
            log(f"  SKIPPED    {target.sm_cluster}: {target.reason}")
        elif target in refused:
            log(f"  REFUSED    {target.sm_cluster}: {target.reason}")
        elif outcome is None:
            log(f"  SAME RUN   {target.sm_cluster}: {target.reason}")
        elif outcome.status == "COMPLETED":
            log(f"  COMPLETED  {target.sm_cluster} ({target.workflow_id})")
            for line in describe_result(outcome.result):
                log(f"             {line}")
        else:
            if by_id.get(target.workflow_id) is target:
                failed += 1
            log(f"  {outcome.status:<10} {target.sm_cluster} ({target.workflow_id}) in phase {outcome.phase or '?'}")
            log(f"             {outcome.error}")
    if failed:
        log(f"{failed} of {len(targets)} csi.yaml did not get their storage networks: the job fails.")
        return 1
    log("Every csi.yaml added on this branch has its storage networks.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
