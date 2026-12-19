# Adding a feature to KafkaPulse

Use the [business requirements](KafkaPulse-BRD.md) to decide what belongs in a release. For a normal change, copy the short request below into an issue. Update the BRD only when a change affects business scope, permissions or release criteria.

## 1. Write one small request

- **Workflow and BRD ID** — Who needs this and what are they trying to do?
- **Today** — What works now and how can another person reproduce it?
- **Change** — What single behavior should change? What must stay the same?
- **Access and data** — Which users, topics, records and external services are affected?
- **Acceptance** — Give a successful example, a denied or empty example and a regression check.
- **Release** — Who verifies it, how is it enabled and how can it be reversed?

## 2. Protect the working version

Check Git is available and run these commands at the repository root. Use the current working revision only after verifying it. If there are local edits, identify and preserve them before branching. Never commit runtime data or credentials.

```powershell
git status --short --branch
git log -1 --oneline
```

Record the working commit and keep its deployable build. When the tree is clean and the starting revision is correct, isolate the change. A separate worktree leaves the original folder untouched.

```powershell
git worktree add -b feature/topic-pins ../KafkaPulse-topic-pins HEAD
Set-Location ../KafkaPulse-topic-pins
```

Install frontend dependencies with `pnpm install --frozen-lockfile` inside the new frontend folder. Use independent development settings and synthetic Kafka data. A worktree isolates files only. Sharing the same Kafka cluster, ports or data files can still affect the running application. See the [local runbook](../HANDOFF.md) for service defaults.

## 3. Change the smallest relevant area

| Change | Start here | Keep stable |
|---|---|---|
| New tab or interaction | A focused component and hook under frontend/src/features/ | Keep App.tsx responsible for wiring. Reuse the existing design tokens, keyboard patterns and reduced-motion behavior. |
| New API field | backend/internal/api, frontend/src/types.ts and frontend/src/api.ts | Add optional fields first. Keep existing consumers working and return empty arrays for empty lists. |
| Kafka operation | backend/internal/kafka and a narrow API handler | Enforce permissions on the server, audit writes and test denied requests directly. |
| Sensitive data | Shared backend policy before serialization | Verify REST, SSE, MCP and AI separately. Hiding text in React is insufficient. |
| Persistent settings | Relevant store and configuration loader | Preserve omitted secrets. Test reading old files, upgrading and restoring a compatible backup. |

Capture existing behavior in a test before changing it. If a component needs extraction, move it unchanged and verify that move in its own review. Keep unrelated cleanup out of the feature.

## 4. Worked example — pin a topic for this session

**BR-08.** An operator repeatedly looks for the same topic during an incident. Offer a pin button and a pinned section above the existing list. Keep the original list, search results, message viewer and backend unchanged.

1. Add a baseline test for selecting a topic and clearing a search. The current frontend has no test script. A suggested first tooling change is Vitest with React Testing Library. Until it lands, record the manual steps and results.
2. Add a small component and hook under `frontend/src/features/topicPins/`. Store only topic identifiers in React memory. Clear them on cluster change, logout or identity change. Render only topics still returned by the authorized list.
3. Introduce a proposed Vite build switch `VITE_TOPIC_PINS`. Enable only for the literal value `true`. Missing or false preserves the existing screen. This switch is public and must never control access to sensitive data.
4. With the switch off, verify the original list and keyboard navigation. With it on, pin and unpin using mouse and keyboard. Verify no duplicates, no stale pins after switching clusters, no hidden topic names after permission changes and no crash with an empty list.
5. Ask an operator to find the same topic twice and report whether pins help. To reverse, redeploy the prior frontend or rebuild and deploy with the switch off. A Vite build switch cannot be changed on an already built bundle.

This is a proposed exercise. The feature, switch and test runner are not installed by this guide.

## 5. Verify before and after

Run from the worktree root on both the baseline and candidate. Stop on any failing command and record whether the failure predates the change.

```powershell
Push-Location backend
try {
    go test -count=1 -v ./...
    if ($LASTEXITCODE -ne 0) { throw "Backend tests failed" }
    go build ./...
    if ($LASTEXITCODE -ne 0) { throw "Backend build failed" }
} finally { Pop-Location }

Push-Location frontend
try {
    pnpm run build
    if ($LASTEXITCODE -ne 0) { throw "Frontend build failed" }
} finally { Pop-Location }

git diff --check
git status --short
```

The frontend build checks types and bundling. Exercise the UI separately. On the development broker, open a seeded topic, inspect a message, start and stop live tail, check group lag and open monitoring. Test role denials in an authentication-enabled environment. Run the frontend test suite once added.

## 6. Review, release and recover

- [ ] One pull request describes the user outcome, BRD ID, changed files, before-and-after evidence and remaining risks.
- [ ] The reviewer can reproduce both existing and new behavior. No secrets or real customer records appear in fixtures, screenshots or logs.
- [ ] The feature owner has named a fallback build and tested reversal. Mandatory privacy controls always fail closed.
- [ ] Pilot users confirm the change on synthetic data. Compare errors and task results with the baseline before expanding.
- [ ] Update HANDOFF.md for changed routes or behavior and README.md for changed setup. Record the released revision.

## Reusable request for an AI coding assistant

> Implement [one behavior] for [user] under [BRD ID]. First identify the existing workflow and add a regression check. Work in an isolated branch or worktree from a verified baseline. Preserve unrelated behavior and document any API, permission or storage changes. Use synthetic data. Test the original behavior and the new behavior, run the repository checks, and report changed files, test evidence, remaining risks and rollback steps. Do not deploy or modify production data.
