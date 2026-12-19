# One task per session

**Current stage** — implementation. [PR #1](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/1) established [e04a6f9](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6) as the approved specification. Use the [linked issues](docs/tasks/README.md#issue-index) and follow their prerequisites. Live AWS work needs separate approval.

## Pull requests

Work on a topic branch. Submit every change through a pull request and squash-merge the approved head through GitHub. Keep the approved base revision, evidence and any remaining qualification work visible in the PR. Never push changes directly to the default branch.

## Start or resume

1. Open the assigned file, for example [T30](docs/tasks/T30.md). If you only have a title, use the [index](docs/tasks/README.md#issue-index). Check the assigned issue, approved revision, local diff and previous handoff.
2. Check **Needs** against the actual files and completed issues. If a required interface is missing, name the prerequisite and stop that part. Never invent its behaviour.
3. Read **Issue criteria** for this ID, the **Read first** section and the specific R and V sections for the current check. Follow further links only to resolve a dependency. Read one heading at a time.
4. Pick one observable outcome. Write the failing test, make the smallest change in the proposed files, then rerun it. Check available scripts first. Report an absent command or zero selected tests. Keep the issue open until all required evidence exists.

See the [worked session](docs/tasks/walkthrough.md) for an example prompt, bounded reading command and restart point.

## Rules that apply to every task

- Preserve the six stacks and one release model for both paths. Use TypeScript Lambda durable functions for orchestration.
- Keep unverified WAL volumes. Require positive drain evidence. Preserve disabled-period exclusions through rollback and replay.
- Use synthetic inputs and local tests. Keep credentials, real identifiers and telemetry out of logs, commits and handoffs.
- If contracts conflict, identify both sections and pause the affected change. Reconcile the decision, blueprint, requirement, task files, issue and tests together. Preserve IDs.

## Leave a handoff

```text
Task and revision
One outcome attempted
Files changed
Command, selected tests and observed result
Missing evidence or blocker
Next single action and section to open
```
