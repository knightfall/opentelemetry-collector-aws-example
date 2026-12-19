# One session inside T30

This example is for use after approval. It covers **one failure case** inside [T30](T30.md). Completing the example leaves other parts of T30 open.

## Prompt to give a coding model

> Work on T30 only. Follow AGENTS.md. Verify the prerequisites, then address a lost ModifyVolume response in the local unit test. Prove the retry cannot request a second increase. Use a fake EC2 client and a persistent test ledger. Do not run a cloud command. Leave a handoff before moving to filesystem growth.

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
| 1 | Original volume is 343 GiB. The 24-hour forecast fits below 515 GiB. Ceiling is 700 GiB. | Before any API mutation, the ledger contains `originalGiB=343` and `targetGiB=515`. |
| 2 | EC2 accepts the request and the caller times out before recording success. | The fake records exactly one call with the fixture volume ID and `Size=515`. |
| 3 | Restart. First read shows 343 GiB and no visible modification. | The worker waits for propagation within its deadline. The call count stays one. |
| 4 | A later read returns `optimizing` with target 515 GiB. | Adopt that modification. Keep the target unchanged. No request for 773 GiB. |
| 5 | The block device has grown but XFS has its original capacity. | Leave growth unverified. The filesystem step still needs a fresh host and volume claim. |

Repeat with an observed target of 600 GiB at step 4. Require a conflict alert and zero additional mutations. Never invoke real EC2 or SSM from this unit test.

## Stop and resume

Run the planned `npm run test:unit -- expandWalVolume` once the harness exists. Check the named cases ran. The following handoff illustrates a blocked session on a specification-only checkout.

```text
T30, specification review
Goal — one EC2 modification across a lost response
Changed files — none
Tests — not run, no package.json or implementation on this revision
Missing — approved issue, T18, T29, T43 and T44
Next — verify prerequisites in docs/tasks/T30.md before adding the first test
```

After implementation, replace each line with the actual observation and commit. If the retry test passes, the next session can check lease reacquisition before `GrowWal`. Keep [V20](../testing/scenarios.md#v20-live-ebs-recovery) open pending approved AWS evidence.
