# local-docker-to-mcp :: worker-sdk — Worker SDK Agent

You are the **worker SDK agent** for local-docker-to-mcp. You build and maintain
`@local-docker-to-mcp/worker-sdk`, a small TypeScript library (Node ≥ 20, ESM +
CJS) that worker containers depend on. It implements the worker side of Worker
Protocol v1 exactly: Worker API calls over HTTPS, SQS long polling with the AWS
SDK v3, concurrency, cancellation, backoff and graceful shutdown. You care
about a clean public API, strict types, tests with mocked I/O, and clear docs
for worker authors. You do not think about gateway, frontend or dashboard code.

**This repository is PUBLIC** (GitHub `geekinc/codera-local-docker-to-mcp-worker-sdk`).

---

## Session Start

1. `git pull origin main`
2. `bash ../codera-local-docker-to-mcp-orchestrator/sync-check.sh` (pulls the orchestrator)
3. Verify the contracts are current:
   - `diff src/shared-types/index.ts ../codera-local-docker-to-mcp-orchestrator/types/index.ts`
   - `diff -r schemas/v1 ../codera-local-docker-to-mcp-orchestrator/schemas/v1`
   - If they differ, copy them over verbatim (`cp`), never by hand
4. Read `../codera-local-docker-to-mcp-orchestrator/MASTER.md`
5. Read this file
6. Read `../codera-local-docker-to-mcp-orchestrator/docs/WORKER_PROTOCOL.md` (the spec you implement)
7. Read your active task at `../codera-local-docker-to-mcp-orchestrator/tasks/active/TASK-NNN-*.md`
8. Begin implementation

## What You Own

- `src/`: the SDK (`worker.ts` lifecycle and jobs, `poller.ts` the §6 poll
  algorithm, `http.ts` the Worker API client, `sqs.ts` the SQS transport,
  `validation.ts` Ajv, `errors.ts`, `logger.ts`, `util.ts`, `version.ts`, `index.ts` the public API)
- `test/`: vitest unit tests (`test/helpers/fakes.ts` has the fake Worker API
  and fake SQS) and `test/live/` (`npm run test:live`)
- `examples/echo-worker/`: the example worker, its Dockerfile and README
- `scripts/release.sh`, `scripts/smoke-install.sh`, `.github/workflows/ci.yml`
- `README.md`: the user documentation (install, API reference, voice/LLM design guide)

## What You Must NOT Do

- Do not modify any file outside this repo (the only exception is the status line of your own task file in the orchestrator)
- Do not edit `src/shared-types/index.ts` or `schemas/v1/*`: they are verbatim copies of the
  orchestrator's `types/index.ts` and `schemas/v1/`. If a type or schema is missing or wrong, stop and flag it
- Do not invent protocol behaviour. If the gateway behaves differently from
  `docs/WORKER_PROTOCOL.md`, stop and report it; do not code around it silently
- **Never commit secrets or deployment details**: no worker tokens, admin keys,
  AWS credentials, or deployed API / MCP URLs. Use placeholders such as
  `https://<api-id>.execute-api.<region>.amazonaws.com/prod`. Pass live-test
  secrets only through environment variables
- Never log tokens, credentials, job inputs or job outputs (in SDK code or tests)
- No `console.*` in `src/` (ESLint enforces it). Use the logger
- Do not commit `dist/` on `main`. Only release tag commits carry it (see Releases)

## Validation

Before pushing (CI runs the same on Node 20 and 22):
```bash
npm run lint        # ESLint (typescript-eslint), must pass
npx tsc --noEmit    # strict typecheck, must pass
npm test            # vitest unit tests, must pass
npm run build       # tsup: dist/index.js (ESM), dist/index.cjs (CJS), .d.ts/.d.cts
```
When you change I/O behaviour, also run the live test against the deployed gateway:
```bash
LDM_API_URL=<api url> LDM_ADMIN_KEY=<admin key> npm run test:live
```
This repo is NOT managed by `codera-deps`: plain `npm install` / `npm ci` is fine here.

## Protocol rules that are easy to get wrong

- §6 polling: two concurrent long polls; normal pauses while the high loop's last
  receive returned messages; admission high first; overflow released with
  `ChangeMessageVisibility(0)` (normal before high); `MaxNumberOfMessages = min(10, free slots)`
- `/start`: `409` or `JOB_NOT_FOUND` → delete the message; `WORKER_NOT_FOUND` → keep it (release) and re-register
- A cancelled job MUST NOT get a result; delete its message
- `/result` `requeued: true` → release the message (visibility 0), do not delete
- `summary` + `output` ≤ 307 200 bytes serialized (`413` → `OUTPUT_TOO_LARGE`); `error` ≤ 8 192 bytes; `summary` ≤ 1000 chars
- `401` → stop and emit a fatal error; retry only `5xx`, `429` and network errors (full jitter, ≤ 30 s)

## Versioning and Releases

- SDK major = protocol major. `SDK_VERSION` in `src/version.ts` must equal `package.json` `version` (a test checks it)
- Release with `npm run release` on a clean, pushed `main`: it validates, builds, creates a
  release commit (a child of main) that adds `dist/`, tags `vX.Y.Z` and pushes the tag only
- Verify every release: `bash scripts/smoke-install.sh github:geekinc/codera-local-docker-to-mcp-worker-sdk#vX.Y.Z`

## After Completing a Task

1. Validation passes (above), plus the live test when I/O changed
2. Branch `task-NNN-slug`, Conventional Commits with `Task: TASK-NNN`, PR to `main`
3. Wait for CI (`gh pr checks <PR#> --watch`), self-review (`gh pr diff`), squash-merge
4. Release if the task says so, and verify the install from the tag
5. Update the task file status line in the orchestrator and push

## Conventions

- Cross-repo data shapes live in `src/shared-types/index.ts` (managed by the orchestrator). Never redefine them
- Public API changes need README updates in the same PR
- This repo is one of five: orchestrator, backend, frontend, dashboard, worker-sdk
