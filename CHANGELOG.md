# Change history

## Blueprint v3 · initial review

The first repository revision captures the decisions reached during design. Versions 1 and 2 describe earlier design discussions. They were never deployed.

| Revision | Decision | Impact on this baseline |
| --- | --- | --- |
| 1 | Compare a dedicated EBS WAL with a replicated MSK buffer, support three destinations and two deployment paths. | Both modes use private TLS, measured sizing and the same switch behavior. |
| 2 | Select Ubuntu 24.04, require verified draining and pause on timeout, add emulator coverage, ESLint and CDK Nag. | Both update paths use the same evidence requirements. |
| 3 | Select TypeScript Lambda durable functions for orchestration. | The automation stack, failure recovery, testing and tasks T42–T48 use durable execution. Step Functions is a historical alternative only. |

Pending owner review of the specification. GitHub issue numbers, implementation changes and verification evidence will be added in later revisions.
