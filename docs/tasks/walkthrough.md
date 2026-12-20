# One session inside T30

This example covers **one failure case** inside [T30](T30.md). Completing the example leaves other parts of T30 open.

## Prompt to give a coding model

> Work on T30 only. Follow AGENTS.md. Verify the prerequisites, then verify a lost ModifyVolume response in the local durable test. Prove the retry cannot request a second increase. Use a fake EC2 client and a persistent test ledger. Do not run a cloud command. Leave a handoff before moving to filesystem growth.

## Load only the relevant sections

Start with [T30](T30.md) and [its checklist](operations.md#t30). In a shell at the repository root, this prints just the WAL operation contract. On GitHub, use [the same heading](../automation/protocol.md#wal-operations).

```bash
awk -v heading="## WAL operations" '
  $0 == heading { show=1; next }
  show && /^## / { exit }
  show { print }
' docs/automation/protocol.md
```

Read the `ModifyVolume` row of [lost responses](../automation/protocol.md#lost-response-traces) and step 3 of [V09](../testing/scenarios.md#v09-wal-resize-and-limits). Only load the [growth calculation](../sizing/capacity.md#automatic-growth-decision) if the target is unclear. T29 supplies the pressure decision.

## Build the smallest failing case

Assume valid attachment, leases, tags, modification budget and a fresh decision. Freeze time and fix the operation ID to `grow-wal-0042-01`. Keep the fake EC2 state and ledger across a restart. Discard local variables.

| Step | Fixture response | Observable assertion |
| --- | --- | --- |
| 1 | Original volume is 343 GiB. The 24-hour forecast fits below 515 GiB. Ceiling is 700 GiB. | Before any API mutation, the WAL record contains `growth.size=343`, `growth.target=515` and `growth.phase=REQUESTED`. |
| 2 | EC2 accepts the request and the caller times out before recording success. | The fake records exactly one call with the fixture volume ID and `Size=515`. |
| 3 | Restart. First read shows 343 GiB and no visible modification. | The worker waits for propagation within its deadline. The call count stays one. |
| 4 | A later read returns `optimizing` with target 515 GiB. | Adopt that modification. Keep the target unchanged. No request for 773 GiB. |
| 5 | The block device has grown but XFS has its original capacity. | Leave growth unverified. The filesystem step still needs a fresh host and volume claim. |

Repeat with an observed target of 600 GiB at step 4. Require a conflict alert and zero additional mutations. Never invoke real EC2 or SSM from this unit test.

## Stop and resume

Use the [growth tests](../../tests/unit/expandWalVolume.test.ts) for target selection, budget, conflicting modifications and geometry. The [local durable runner](../../tests/durable/growth.test.ts) exercises the lost response, delayed EC2 visibility and refusal to resize a root disk. It also restarts after each persisted phase. Once XFS growth is measured, an optimization poll must leave maintenance unblocked. A changed volume mapping or conflicting target blocks the operation. Run the two commands below. Preserve the test names and record the tested revision with `git rev-parse HEAD`.

```sh
npm run test:unit -- expandWalVolume
npm run test:durable -- growth
```

A handoff for these fixtures can be short.

```text
T30 · response dropped after EC2 accepted the resize
Scope — growth calculation and local durable handler
Tests — 3 unit cases and 12 durable cases
Observed — 343 to 515 GiB, one modify, one XFS grow, verified capacity
Negative controls — conflicting size rejected, root device caused zero changes
Missing — live EBS timing, device identity, quota and post-growth telemetry
Next — review V20 with the authorized sandbox operator
```

The local runner supplies simulated EC2, quota, SSM and time responses. The lost-reply test observes the accepted target on readback. It does not prove the actual duration of EC2 propagation. Keep [V20](../testing/scenarios.md#v20-live-ebs-recovery) open pending approved AWS evidence.
