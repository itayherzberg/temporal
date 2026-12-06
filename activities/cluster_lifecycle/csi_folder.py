"""The block sig's csi folder, for allocate-pflex-segment: which storage array a cluster uses.

The `block` tenant deploys its `csi` operator to a cluster by adding
`<cluster folder>/csi/csi.yaml` to its day2 sig (`redbull/gitops-day2-prod/sigs/block`).
That deploy config names the chart's values file for the cluster's storage
array, `extraValuesFile: [<dir>/]values-<storage-name>.yaml`, and the storage
name is taken from there: the file is the one place block already says which
array the cluster is on.

Plain parameters, no settings and no Temporal (CLAUDE.md §1); the git client is
activities/git_repo.py.

The branch is the CALLER's: block's main cannot be pushed to, so its pipeline
runs on a feature branch and names it. Three things follow:
  * the read is `git_repo.read_once`, a throwaway clone, never a cached
    snapshot: a snapshot is kept per (repo, branch) for the life of the pod,
    and feature branches are many and short-lived;
  * a branch that does not exist is ValuesBranchNotFoundError, which THIS
    call's workflow lists as non-retryable: a wrong request, not a repo to fix;
  * the branch's content is not trusted. The file must be a regular file of the
    clone reached through no symbolic link, at most MAX_FILE_BYTES, and nothing
    the YAML parser says about it enters an error (history records errors
    verbatim, and the API that starts the run has no auth).
"""

from __future__ import annotations

import re

from activities import day1_repo, git_repo
from activities.cluster_lifecycle import sig_tree
from shared import day2_paths
from shared.exceptions import CsiFileNotFoundError, CsiStorageNameError, Day2PathInvalidError
from shared.models.segment_lifecycle import CsiFolder, CsiFolderRequest

EXTRA_VALUES_KEY = "extraValuesFile"
# `values-<storage-name>.yaml`, the storage name as the Segments Manager accepts
# one (letters, digits, `_`, `-`, `.`; at most 100 characters).
_VALUES_FILE = re.compile(r"^values-(?P<storage_name>[A-Za-z0-9][A-Za-z0-9_.-]{0,99})\.yaml$")
_MAX_VALUE_CHARS = 300


def storage_name_of(extra_values_file: object) -> str | None:
    """`pflex/values-pflex-site1-a.yaml` -> `pflex-site1-a`; None for anything not of that form.

    Only the file NAME is read: directories before it are the chart's layout."""
    if not isinstance(extra_values_file, str) or not extra_values_file or len(extra_values_file) > _MAX_VALUE_CHARS:
        return None
    match = _VALUES_FILE.fullmatch(extra_values_file.rsplit("/", 1)[-1])
    return match.group("storage_name") if match else None


def parse(text: str, where: str) -> tuple[str, str]:
    """(extraValuesFile, storage name) from csi.yaml's text, or CsiStorageNameError.

    The parser's own words are never carried: `where` and a fixed sentence are."""
    document, problems = day1_repo.load_yaml(text, where)
    if not isinstance(document, dict):
        raise CsiStorageNameError(f"{where} is not one YAML mapping, so it names no storage array")
    if any(f"key {EXTRA_VALUES_KEY!r} is written twice" in problem for problem in problems):
        raise CsiStorageNameError(f"{where} writes `{EXTRA_VALUES_KEY}` twice, so the storage array is ambiguous")
    if EXTRA_VALUES_KEY not in document:
        raise CsiStorageNameError(
            f"{where} has no `{EXTRA_VALUES_KEY}` — the storage array is read from it "
            "(`extraValuesFile: values-<storage-name>.yaml`)"
        )
    value = document[EXTRA_VALUES_KEY]
    storage_name = storage_name_of(value)
    if storage_name is None:
        shown = repr(value)
        raise CsiStorageNameError(
            f"{where}: `{EXTRA_VALUES_KEY}` is {shown[:_MAX_VALUE_CHARS]}{'…' if len(shown) > _MAX_VALUE_CHARS else ''}, "
            "not a file named `values-<storage-name>.yaml` — the storage array's name is read from that file name"
        )
    return value, storage_name


async def read(*, repo_url: str, token: str, request: CsiFolderRequest) -> CsiFolder:
    """The cluster's csi.yaml on the request's branch of the block sig, and the storage array it names."""
    parts = sig_tree.location(request)
    problem = day2_paths.branch_problem(request.branch)
    if problem is not None:
        raise Day2PathInvalidError(f"branch {request.branch[:200]!r} of the block sig: {problem}")
    path = day2_paths.csi_file_path(**parts)
    where = f"{path} on branch {request.branch} of the {day2_paths.BLOCK_SIG} sig"
    async with git_repo.read_once(
        repo_url=repo_url, token=token, repo=f"{day2_paths.BLOCK_SIG} sig", prefix="csi-folder-",
        branch=request.branch,
        missing_message=f"the {day2_paths.BLOCK_SIG} sig has no branch {request.branch!r} (the request's `branch`)",
    ) as sig:
        revision = sig.revision
        link = sig_tree.link_in(sig.path, path)
        if link is not None:
            raise CsiFileNotFoundError(f"{where}: `{link}` is a symbolic link — csi.yaml must be a regular file")
        file = sig.path / path
        if not file.is_file():
            raise CsiFileNotFoundError(
                f"no {where} — push the csi folder to that branch first, or the request's csi_path is wrong"
            )
        size = file.stat().st_size
        if size > sig_tree.MAX_FILE_BYTES:
            raise CsiFileNotFoundError(
                f"{where} is {size} bytes — a deploy config is read up to {sig_tree.MAX_FILE_BYTES}"
            )
        try:
            text = file.read_bytes().decode("utf-8")
        except UnicodeDecodeError:
            raise CsiStorageNameError(f"{where} is not UTF-8 text, so it names no storage array") from None
    extra_values_file, storage_name = parse(text, where)
    return CsiFolder(
        path=path, branch=request.branch, revision=revision,
        extra_values_file=extra_values_file, storage_name=storage_name,
    )
