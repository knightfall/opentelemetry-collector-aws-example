# Contributor guide

## Establish context

1. Read [the blueprint](docs/blueprint.md) for the system boundary and current delivery stage.
2. Find the task in the [backlog](docs/tasks/README.md). Read its requirement rows, dependencies, linked contracts, relevant [decisions](docs/decisions/README.md) and verification scenarios. Follow relative links at the checked-out revision.
3. Check the owner's latest review and the issue associated with the task. A task definition or a passing local test alone does not mean a feature has shipped.

## Preserve the invariants

- Keep the six stack boundaries and one versioned configuration model for normal and fast releases. Place orchestration in TypeScript Lambda durable functions.
- Keep WAL identity stable across restarts and isolate recovery from live ingress. Never infer a clean drain from missing observations. Never erase unverified storage.
- Treat off-period data as ineligible for the disabled destination. Neither rollback nor recovery can broaden its eligibility.
- Keep secret values on the host that needs them. Use synthetic examples and scrub test evidence. Never commit credentials, AWS account metadata, generated certificates, CDK output, queues or telemetry payloads.
- Default to local, offline-safe tests with dummy identities. Live cloud changes require authorization for the specific environment.

## Make a change reviewable

For a behavior change, update the canonical contract, decision record, requirements matrix, affected task text, issue and tests together. Preserve historical IDs. Mark superseded decisions and link their replacements. Describe migration, rollback and pending-data effects. If a requested change contradicts a requirement, surface it explicitly for resolution and record the decision.

Use the [test plan](docs/testing/strategy.md) and the task's V identifiers. Record the commit, commands actually run, environment, dependency versions and initial and final observations. Report skipped tests and outstanding evidence. Link the implementation PR to the tracked task and update its status only when its acceptance evidence exists.

This revision contains specifications only. Future command names and paths in the documents express planned interfaces. Once implemented, verify commands against the checked-in package scripts before running them.
