# allocate-pflex-segment from block's tenant CI

Adding a cluster's `csi/csi.yaml` to this repo deploys the PowerFlex csi operator to that
cluster. The cluster also needs the storage array's four networks: the Segments Manager has
to allocate them, and the `redbull` sig needs `nncp-pf/values.yaml` for the cluster. The
**allocate-pflex-segment** workflow does both. This repo's tenant CI starts it for every
csi.yaml a merge request adds, and the job fails if the workflow fails.

The source of truth for `.gitlab-ci-tenant.yml` and `scripts/allocate_pflex_segment.py` is the
workflows repo, `deploy/block-sig-ci/`, where they are tested. Copy them from there, from git
(`git archive`, or the files as committed, never a working tree's `__pycache__/`); do not edit
them here.

## Where it runs

The platform's `.gitlab-ci.yml` (owned by the platform, CODEOWNERS) runs pipelines for merge
requests only. A plain push, including the merge to `main`, creates no pipeline. Its last job,
`tenant-ci` (stage `.post`, `strategy: depend`), runs this repo's `.gitlab-ci-tenant.yml` as a
child pipeline. That child runs only after the platform's checks (`default`: path-lint,
operator-refs-lint) passed: a merge request the platform's checks refuse starts nothing. Its
result is the merge request pipeline's result, so a red job here makes that pipeline red, and
with "Pipelines must succeed" on, that blocks the merge.

`allocate-pflex-segment` is the tenant file's job. Every job in that file needs the
child-pipeline rule (`$CI_PIPELINE_SOURCE =~ /^(pipeline|child_pipeline|parent_pipeline)$/`).
A job without it is dropped in the child, and an empty child fails `tenant-ci`. For the same
reason the job has no `rules:changes`: it runs for every merge request, and one that adds no
csi.yaml ends green in seconds. To add another tenant check, add its stage to `stages:` and
give the job the same rule.

## What a merge request pipeline does

1. It lists the `csi.yaml` files the merge request's branch **adds** compared with its target
   branch (`main`), measured from where the branch left it. Only two shapes count:
   - `sites/<site>/<env>/mces/<mce>/<cluster>/csi/csi.yaml` (a hosted cluster)
   - `sites/<site>/<env>/mces/<mce>/in-cluster/csi/csi.yaml` (the MCE itself)

   An edit to a csi.yaml that is already on `main` starts nothing. A UPI cluster's csi.yaml
   is logged and ignored.
2. It **checks first**, in the Segments Manager (a public read, no token). If the cluster
   (`ocp4-<cluster>`) is already attached to the array its csi.yaml names, and the
   workflow's last run for that cluster did not fail, then nothing is started: the job logs
   `SKIPPED` and stays green. In every other case the workflow is started, and the
   workflow gives the real answer. That includes the check itself not being able to read
   something.
3. It **starts** `POST /workflows/segment-lifecycle/allocate-pflex-segment`
   `{"csi_path", "branch": "<the merge request's source branch>"}` for each file, all at
   once. The workflow reads csi.yaml on that branch, so a merge request from a fork is
   refused: push the branch to this repo. If a run is already going for the cluster (a 409),
   the job waits for that run instead. A 423 — the cluster's release-pflex-segment is running —
   is a refused start: the job fails, and a push after that run ended starts it again.
4. It **waits** for every run, at most `PFLEX_TIMEOUT_SECONDS`, then prints each outcome:
   the array, the four /24s, and the commit in the `redbull` sig. The job fails if any run
   failed, was refused, or is still running at the deadline. A run still running carries on
   by itself, and the next pipeline waits for it.

Every push to the merge request's branch runs the pipeline again. A cluster whose run failed
(for example, a hand-edited `nncp-pf/values.yaml` that conflicts) is started again by the next
push once the cause is fixed. A cluster whose run completed is skipped.

**Do not merge a merge request whose pipeline is red.** Once a csi.yaml is on `main` it is
never "added" again, so if it is merged with its run failed, someone has to start the
workflow by hand. GitLab's "Pipelines must succeed" setting enforces this. Every merge request
in this repo gets a pipeline, so turning that setting on blocks nothing else.

## Settings

| CI/CD variable | Required | Value |
|---|---|---|
| `WORKFLOWS_API_URL` | yes, **not Protected** | workflows-orchestrator-api, e.g. `https://workflows-orchestrator-api-redbull-workflows.apps.<hub>` |
| `SEGMENTS_MANAGER_URL` | yes, **not Protected** | the Segments Manager, e.g. `https://segments-manager-segments-manager.apps.<hub>` |
| `PFLEX_CI_IMAGE` | no | the job's image: Python 3.10+ **and git**. The default, `xxx/redbull-docker/quay.io/python-git-yq:3.10-slim`, is day1's image with its registry written as `xxx/`: **replace `xxx/` with the real registry** in `.gitlab-ci-tenant.yml`, or set this variable. An image without git (`python:3.11-alpine`, say) cannot work: the script diffs the branch |
| `PFLEX_TIMEOUT_SECONDS` | no | how long to wait for the runs, default `1800` |
| `PFLEX_POLL_SECONDS` | no | seconds between status reads, default `10` |
| `PFLEX_CI_TLS_VERIFY` | no | `true` to verify TLS. It is off by default, like the rest of the air-gap's clients |

A Protected variable reaches only pipelines of protected branches, and a merge request's
branch is a feature branch: the job would stop at "not set" on every merge request.

The job's runner tag is `824-shared-runners`, the platform's jobs' tag as the export shows it.
If this repo's `.gitlab-ci.yml` names another tag, use that one. The runner must be able to
reach both URLs. Neither service needs a token from this job: the workflows API has no auth,
and the Segments Manager's reads are public.

## Files

- `.gitlab-ci-tenant.yml` replaces the placeholder (`tenant-noop`) with the
  `allocate-pflex-segment` stage and job.
- `scripts/allocate_pflex_segment.py` is what the job runs: the standard library only. It sits
  in `scripts/` like the ocp sig's tenant scripts. Nothing day2 reads looks there: the
  ApplicationSets read `sites/` and `defaults/`, and path-lint and operator-refs-lint read
  `sites/`, `defaults/` and `operators/`. Run it by hand on chosen files with
  `WORKFLOWS_API_URL=… SEGMENTS_MANAGER_URL=… CI_COMMIT_BRANCH=<branch> python3 scripts/allocate_pflex_segment.py <csi.yaml>…`.
