# Git workflow

## Branches and integration

Start each independent change from an up-to-date `dev`. Name the branch
`<owner>/<short-kebab-case-topic>`, for example `herry/runtime-affinity`.
Use one branch and one pull request per reviewable outcome. A branch can
contain several commits when each is a useful step toward that outcome.

Open feature and fix PRs against `dev`. Promote this repository's `dev` to
`main` through a separate PR. Do not push directly to either integration
branch. See [branch protection](.github/branch-protection.md) for
remote enforcement.

For work that depends on an unmerged branch, record the prerequisite and
base commit. Review only the dependent delta while the prerequisite is open.
After it lands, reconcile with `dev`, inspect the full PR diff and rerun
applicable checks. Avoid unrelated changes and long chains of dependent PRs.

## From architecture to features

For a cross-cutting change, agree on the affected contracts first. Describe
ownership, interfaces, ordering, resource limits and failure handling in the
owning documents. Then deliver independently testable capabilities in dependency
order. Integrate them in the first feature that needs them. Keep the
[roadmap](docs/roadmap.md) as the source of product milestones.

For example, a dedicated writer could land in these steps, each with its
own review scope.

| Branch | Example commit subject |
| --- | --- |
| `herry/architecture` | `docs(architecture): define reader and writer ownership` |
| `herry/runtime-core` | `feat(runtime): start and join dedicated worker threads` |
| `herry/runtime-affinity` | `feat(runtime): verify CPU placement before worker startup` |
| `herry/pipeline-execution` | `feat(pipeline): poll bounded input queues on the writer thread` |

Local fixes can go directly to the affected feature. Keep independent CI,
formatting, dependency and cleanup work separate.

## Commit contract

Each commit should answer one review question. Keep it buildable, testable
and reversible in dependency order. If reviewers could accept one behavior
and reject another, split them. Keep an API change and its required callers
together when splitting would break the build.

- Use an English subject of the form `type(scope): imperative summary`.
  Choose the owning component as the scope. Common types are `docs`, `feat`,
  `fix`, `refactor`, `perf`, `test`, `build`, `ci` and `chore`.
- Explain non-obvious motivation, tradeoffs and compatibility in the body.
  Use `perf` for an evidenced improvement. Describe inconclusive experiments
  and regressions explicitly.
- Include the relevant tests, fixtures, documentation and necessary manifest
  and lockfile changes with the behavior they cover. Include the benchmark
  and evidence required by [testing](docs/engineering/testing.md) for measured paths.
  Keep raw local captures out of Git.

## Before committing and opening a PR

1. Check the branch, base and working tree with `git status --short --branch`.
   Account for staged, unstaged and untracked work. Preserve unrelated edits.
2. Stage explicit paths or hunks. Inspect `git diff --cached` and run
   `git diff --cached --check`. Verify the staged change stands on its own
   without relying on unstaged files.
3. Run applicable [development checks](README.md#development) and
   [repository reviews](AGENTS.md#required-review-and-validation).
   For documentation-only changes, check links and consistency.
4. Review the commit series and cumulative diff against the intended base.
   For a PR to `dev`, use `git log --oneline dev..HEAD` and
   `git diff --stat dev...HEAD` after updating the local base.
5. Follow the [PR description guidelines](#pr-descriptions) and the
   [review disposition process](.github/ai-review.md) for the revision being merged.

## Deferred work and issue closure

Search existing GitHub Issues before opening one. Create or update an issue
for each deferred fix, review finding, measurement gap or latency optimization.
Group work that shares one acceptance decision. Include the originating PR or
evidence, what remains, how to verify it and any prerequisite or milestone.
Link the issue from the relevant PR and roadmap entry where applicable.

Use `Refs #123` in the PR body for partial progress. When the change meets the
issue's acceptance criteria, use `Closes #123` for each resolved issue in the
PR targeting the default branch (currently `dev`). GitHub closes it on merge.
For a different target, carry the closing reference into the integrating PR.
Verify closure after merge. See [GitHub's linking rules](https://docs.github.com/en/issues/tracking-your-work-with-issues/using-issues/linking-a-pull-request-to-an-issue).

## PR descriptions

Aim for a 30-second first read. Open with the problem, why it matters and
what changes for callers. Point reviewers to the most important risk or
design decision. Group related changes by outcome and skip the commit list
GitHub already shows.

Keep prerequisites, validation results, evidence gaps and rollback implications
visible. Add a **Breaking changes** section only when callers need to adapt.
For measured changes, summarize the before and after results with units and
call out regressions or inconclusive results.

Put reproduction commands, test output, benchmark conditions and detailed
measurements in a GitHub `<details>` block with a descriptive `<summary>`.
Keep enough evidence for reviewers to reproduce the results.

## Amending and reorganizing history

Prefer a new commit for a new responsibility. Amend an unpublished tip only
for the same change or when explicitly requested. Recheck the entire amended
diff and update the subject if the original description no longer fits.
Preserve published history by default. Coordinate any shared rewrite with
the branch owners and obtain explicit authorization before force-pushing
or deleting branches.

Before splitting existing work, save the original tips in a verified local
backup and use fresh branches. Track each source commit and its destination,
including intentionally omitted changes. Compare overlapping trees before
replaying patches. Check each intermediate commit and compare the final
trees, tests and behavior against the saved sources before retiring old work.

For agent setup, see [shared skills](AGENTS.md#shared-skill-sources).
