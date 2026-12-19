# KafkaPulse business requirements and release plan

Draft 0.1 for product, engineering and security review. Priorities, owners and acceptance targets below are proposals. No delivery dates or production approvals are assumed.

## Why revamp Kafka UI?

An operator investigating delayed orders needs to find the right cluster, identify the lagging group and decide what to do without interrupting consumers or exposing customer records. A developer needs to inspect event structure. An administrator needs to know who changed a topic or reset an offset.

KafkaPulse should preserve those everyday Kafka UI workflows while making diagnosis faster and sensitive data access explicit. The existing Go and React application is the starting point. Replace one workflow at a time and retain a known working release throughout the migration.

**First release decision.** Pilot one team on one non-production cluster with synthetic events. Keep the existing console available while comparing results. Move a production workflow only after its owner accepts the comparison and the security and recovery checks below pass.

## Scope and evidence

The repository documents topic browsing, live tail, production of messages, consumer groups, offsets, schemas, Connect, ACLs, monitoring, alerts, AI and MCP. These are candidate capabilities. Their presence does not establish parity with the Kafka UI installation the team uses. Record its version, enabled features and actual workflows before committing to retirement.

The current message endpoints and MCP browsing can return unmasked records. AI redaction covers selected patterns in context and misses free-text questions. Authentication defaults to off. Use synthetic data during the pilot. The Compose file builds the backend without the frontend. Local JSON files and in-process alert evaluation favor one backend instance.

Out of scope for the first release are a wholesale rewrite, automatic migration of Kafka data, replacing the identity provider, multi-replica operation and guaranteed compatibility with every Kafka distribution.

## Business requirements and acceptance

| ID | User outcome | Evidence needed to accept |
|---|---|---|
| BR-01 | Operators can locate the intended cluster and topic. | Using two test clusters with the same topic name, switch clusters and verify that messages and actions refer to the selected cluster. |
| BR-02 | Developers can inspect event structure and follow live events. | Browse a seeded record and receive a second event via live tail. Stop the stream, switch topics and confirm no old records appear. An empty topic has a usable empty state. |
| BR-03 | Support can diagnose delays without changing offsets. | Find the seeded lagging group and partition. Compare offsets with the reference console at a fixed point in time. Confirm the viewer cannot reset them. |
| BR-04 | Authorized staff can make deliberate, traceable changes. | For each approved write, show the cluster, target and effect before confirmation. Verify cancellation makes no request, a denied direct API request makes no change, and a successful change records actor, target, time and outcome. |
| BR-05 | Data owners control who can read a topic and which fields they see. | Use two identities and synthetic markers in keys, headers and nested values. Verify denied topics and masked responses across REST, live tail, raw, hex, MCP and AI. Withhold undecodable protected data. Administrative access alone must not expose PII. |
| BR-06 | Operations can detect incidents and receive actionable alerts. | Trigger a test rule against synthetic lag. Verify one notification during cooldown, recovery status and no sensitive payload in the notification. |
| BR-07 | The platform team can install, upgrade and recover the console. | On a clean host, open the UI, authenticate, browse a test topic, restart and verify saved settings. Restore the prior build and compatible state in a rehearsal. |
| BR-08 | Frequent users can return to important topics quickly. | Pilot optional session-only topic pins using the [feature guide](Feature-guide.md). Defer if pilot users see little benefit. |

BR-01 through BR-05 and BR-07 gate production use. BR-06 gates replacing existing alerts. BR-08 is optional. Any unverified integration stays on the current console or remains disabled in the pilot.

## Kafka UI comparison sheet

The product owner should fill this in with the people doing the work. Compare the same fixtures and permissions. Run writes only on disposable test resources, never twice against a shared target.

| Workflow | Reference version and expected result | KafkaPulse result and evidence | Decision and owner |
|---|---|---|---|
| Select cluster, find topic and inspect partitions | Pending | Pending | Operations |
| Browse messages, filter and follow live events | Pending | Pending | Development |
| Diagnose lag and reset a test group | Pending | Pending | Operations |
| Produce, create and delete disposable topics | Pending | Pending | Administration |
| Inspect schemas, connectors and ACLs | Pending | Pending | Platform |
| Verify access limits and audit records | Pending | Pending | Security |

Use **accepted**, **gap**, or **deferred with owner and fallback**. A required gap blocks migration of that workflow.

## Delivery plan

Each phase ends with a decision. Engineering estimates dates after the baseline, once team capacity, Kafka UI version and target environment are known.

| Phase | Lead | Deliverable and exit condition |
|---|---|---|
| 0. Establish the baseline | Engineering and operations | Record the working revision, dependency versions, test results and reference workflows. Secure a restorable build and sanitized configuration. Reproduce the baseline before changing behavior. |
| 1. Prove the change process | Frontend engineer | Add a frontend test runner and one topic-list regression test in a separate change. Pilot BR-08 behind a default-off switch. Demonstrate both states and reversal. |
| 2. Protect access | Backend engineer and security | Agree on a role and topic matrix. Enforce authenticated access and central masking before data leaves the server. Test BR-04 and BR-05 including disabled integrations, AI questions and logs. |
| 3. Close workflow gaps | Feature owners | Deliver one approved gap per change. Compare BR-01 through BR-03 and BR-06 with the reference console. Document intentional differences and collect user acceptance. |
| 4. Package and rehearse | Platform engineer | Package UI and API together or provide a same-origin proxy. Persist cluster, audit and alert files. Verify TLS, secret storage, backup and rollback under BR-07. |
| 5. Pilot and decide | Product owner | Compare task results and times, review incidents and obtain sign-off. Expand one team at a time. Keep a fallback until each required workflow is accepted. |

## Release scorecard

- **Continuity.** All mandatory comparison scenarios pass on the candidate build. Record the build identifier, tester and evidence for each.
- **Privacy.** Zero unauthorized test markers in responses, outgoing AI requests, notifications or logs. Treat any exposure as a release blocker.
- **Usability.** Time the same operators finding a topic and identifying a lagging partition on both consoles. Compare median times and errors over repeated trials. Investigate slower tasks before expanding.
- **Recovery.** Record the elapsed time and result of one successful restore rehearsal. Agree on the maximum acceptable interruption with operations before production.

## Stop and recovery rules

If data leaks, deny affected access and disable affected integrations first. Follow the incident process. Never roll back to a version that exposes protected data. If a workflow breaks, turn off the optional feature or restore the known compatible build. Recheck permissions, topic browsing, lag and audit records. Reverting UI code cannot undo produced messages, offset changes or topic deletion.

## Decisions to record before production

1. Product owner identifies the reference Kafka UI version, top workflows and acceptable differences.
2. Data owner approves restricted topics, field classifications, permitted readers and audit retention.
3. Platform owner selects the first deployment target, identity provider, backup location and recovery target.
4. Product, security and operations record approval against a specific build, with outstanding risks and owners.

Repository references include [architecture](../HANDOFF.md), [developer conventions](../AGENTS.md), [API authorization](../backend/internal/api/router.go), [AI processing](../backend/internal/ai/client.go) and [Compose packaging](../docker-compose.yml).
