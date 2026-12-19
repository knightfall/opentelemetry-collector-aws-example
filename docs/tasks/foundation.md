# Foundation and quality

[Backlog and issue rules](README.md) · [Requirements](../requirements/traceability.md) · [Verification](../testing/scenarios.md)

The [issue index](README.md#issue-index) links each task to GitHub. Each task inherits the shared completion criteria in the backlog.

## T01

**Initialize the reusable CDK application** · [Focused instructions](T01.md)

- **Prerequisites** — approved specification
- **Requirements** — [R01](../requirements/traceability.md#r01)
- **Contracts** — [stacks](../architecture/stacks.md)
- **Verification** — [V01](../testing/scenarios.md#v01-quality-and-offline-synthesis), [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege)

- [ ] Keep the root LICENSE text intact, set the private package metadata to Apache-2.0 and verify it in CI. Set up a locked Node.js 24 and TypeScript CDK v2 workspace, local CLI, six stack entry points and a runnable example using the same public factory. Keep importable library code free of app creation and account lookups.
- [ ] A clean install and build work in CI. Offline synthesis creates six distinct templates with stable logical IDs. Importing the package alone produces no side effects.

## T02

**Enforce TypeScript and script quality** · [Focused instructions](T02.md)

- **Prerequisites** — [T01](foundation.md#t01)
- **Requirements** — [R01](../requirements/traceability.md#r01)
- **Contracts** — [stacks](../architecture/stacks.md)
- **Verification** — [V01](../testing/scenarios.md#v01-quality-and-offline-synthesis)

- [ ] Enable strict compiler options, type-aware ESLint flat configuration with CDK rules, Prettier checks and ShellCheck on operational scripts. Exclude generated artifacts.
- [ ] Each tool detects a representative violation in a test fixture. Clean inputs pass without rewriting files or tolerating ESLint warnings.

## T03

**Apply CDK Nag to every deployment variant** · [Focused instructions](T03.md)

- **Prerequisites** — [T01](foundation.md#t01)
- **Requirements** — [R01](../requirements/traceability.md#r01), [R05](../requirements/traceability.md#r05)
- **Contracts** — [stacks](../architecture/stacks.md), [controls](../security/controls.md)
- **Verification** — [V01](../testing/scenarios.md#v01-quality-and-offline-synthesis), [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege)

- [ ] Use the AWS Solutions validation pack across the composition. Record individual exceptions with owner, expiry, reasoning and compensating controls. Publish sanitized validation reports.
- [ ] Both modes fail on a deliberately overbroad role or public ingress fixture. Narrow approved exceptions leave other findings detectable.

## T04

**Build credential-free CI and documentation checks** · [Focused instructions](T04.md)

- **Prerequisites** — [T02](foundation.md#t02), [T03](foundation.md#t03)
- **Requirements** — [R01](../requirements/traceability.md#r01), [R21](../requirements/traceability.md#r21)
- **Contracts** — [stacks](../architecture/stacks.md), [operations](../runbooks/operations.md)
- **Verification** — [V01](../testing/scenarios.md#v01-quality-and-offline-synthesis), [V23](../testing/scenarios.md#v23-operator-drills-and-release-evidence)

- [ ] Create pull request checks for locked install, quality gates, strict synthesis, test suites and documentation links. Add checks for unique IDs, complete mappings, dependency cycles and recorded exceptions. Reject differences between a short task file and its grouped prerequisites, requirements or scenarios.
- [ ] A clean runner cannot reach a live AWS target. Intentional stale links, missing scenario references and invalid dependencies fail CI. Required checks are added as their tasks land.

## T05

**Validate deployment and release inputs** · [Focused instructions](T05.md)

- **Prerequisites** — [T01](foundation.md#t01)
- **Requirements** — [R02](../requirements/traceability.md#r02), [R09](../requirements/traceability.md#r09)
- **Contracts** — [configuration](../specifications/configuration.md), [durability](../specifications/durability.md)
- **Verification** — [V01](../testing/scenarios.md#v01-quality-and-offline-synthesis), [V04](../testing/scenarios.md#v04-collector-configuration-matrix), [V07](../testing/scenarios.md#v07-destination-switches-and-backlog)

- [ ] Implement one typed resolver and exported schema. Parse explicit switch booleans, reviewed file settings and expected revision. Enforce ownership, secret references, compatibility and required sizing inputs.
- [ ] Prove all four route combinations and identical effective graphs on both release paths. Invalid flags, missing enabled references and conflicting overrides fail before AWS calls.

## T06

**Calculate measured capacity and cost** · [Focused instructions](T06.md)

- **Prerequisites** — [T05](foundation.md#t05)
- **Requirements** — [R03](../requirements/traceability.md#r03), [R15](../requirements/traceability.md#r15)
- **Contracts** — [capacity](../sizing/capacity.md)
- **Verification** — [V09](../testing/scenarios.md#v09-wal-resize-and-limits), [V22](../testing/scenarios.md#v22-outage-endurance-and-catch-up)

- [ ] Implement the per-signal queue, disk, replication, skew, recovery and cost calculations. Expose assumptions, output units, maximum spend and limiting resources.
- [ ] Reproduce the documented examples. Reject unmeasured live inputs, insufficient caps, non-convergent catch-up and incompatible throughput. Report steady and failure costs separately.
