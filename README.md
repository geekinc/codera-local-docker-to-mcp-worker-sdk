# @local-docker-to-mcp/worker-sdk

The TypeScript SDK for **local-docker-to-mcp workers**. A worker is a container behind a firewall that
does work for the MCP gateway. The gateway exposes each worker capability as an MCP tool, turns every
tool call into a job on an SQS queue, and returns the worker's result to the MCP client.

The SDK implements the whole worker side of **Worker Protocol v1**: registration, heartbeats,
cancellation, credential refresh, the two-queue priority poll, visibility extension, start, progress
and result posting, size limits, retries with backoff, and graceful drain. A worker author declares
capabilities and handlers, calls `start()`, and never writes protocol calls.

- Node.js ≥ 20, ESM and CommonJS, strict TypeScript types included.
- Runtime dependencies: `@aws-sdk/client-sqs`, `ajv`, `ajv-formats`.

---

## Install

The SDK is released as git tags. Pin a tag:

```bash
npm i github:geekinc/codera-local-docker-to-mcp-worker-sdk#v1.0.1
```

This adds `"@local-docker-to-mcp/worker-sdk": "github:geekinc/codera-local-docker-to-mcp-worker-sdk#v1.0.1"`
to your `package.json`. Each tag carries a prebuilt `dist/`, so nothing is compiled at install time.

Installing a `github:` dependency needs `git` on the machine that runs `npm install`. The
`node:*-slim` images do not include it. Install it in your build stage
(`apt-get update && apt-get install -y --no-install-recommends git ca-certificates`), or install the
tag's tarball, which needs no git:

```bash
npm i https://codeload.github.com/geekinc/codera-local-docker-to-mcp-worker-sdk/tar.gz/refs/tags/v1.0.1
```

## Quick start

```ts
import { createWorker, JobError } from "@local-docker-to-mcp/worker-sdk";

const worker = createWorker({
  apiUrl: process.env.LDM_API_URL!,      // https://<api-id>.execute-api.<region>.amazonaws.com/prod
  token: process.env.LDM_WORKER_TOKEN!,  // ldm_wkr_…
  type: "memory-graph",
  version: "0.3.0",
  displayName: "Memory Graph",
  description: "Long-term personal memory stored as a knowledge graph.",
  maxConcurrentJobs: 4,
});

worker.capability<{ query: string; limit?: number }>(
  {
    name: "recall",
    version: "1.0.0",
    title: "Recall memories",
    description:
      "Search long-term memory for facts, people, places and past events relevant to a question. " +
      "Use this before answering anything about the user's own history or preferences.",
    inputSchema: {
      type: "object",
      properties: {
        query: { type: "string", description: "Natural-language question" },
        limit: { type: "integer", minimum: 1, maximum: 50, default: 10 },
      },
      required: ["query"],
    },
    outputSchema: { type: "object", properties: { memories: { type: "array" } }, required: ["memories"] },
    execution: { mode: "sync", expectedDurationMs: 1500, timeoutMs: 15000, priority: "high", idempotent: true },
    effects: "read",
  },
  async (input, ctx) => {
    const memories = await search(input.query, input.limit ?? 10, { signal: ctx.signal });
    if (memories.length === 0) throw new JobError("NOT_FOUND", "No memory matches that question");
    return {
      output: { memories },
      summary: `I found ${memories.length} memories. The best match: ${memories[0].text}`,
    };
  },
);

await worker.start(); // resolves once registered and polling
```

`start()` also installs SIGTERM and SIGINT handlers. On a signal, the worker drains and the process
exits (see [Deployment and shutdown](#deployment-and-shutdown)).

A complete example with a multi-stage Dockerfile is in [`examples/echo-worker/`](examples/echo-worker/).

---

## API reference

### `createWorker(options): Worker`

| Option | Type | Default | Meaning |
|---|---|---|---|
| `apiUrl` | string | **required** | Worker API base URL (the REST API, ending in `/prod`) |
| `token` | string | **required** | Worker token `ldm_wkr_…`. Never logged |
| `type` | string | **required** | Worker type, `^[a-z][a-z0-9-]{0,22}[a-z0-9]$`, not `gateway`. Tools are named `<type>__<capability>` |
| `version` | string | **required** | Your worker's version (1–64 characters) |
| `instanceId` | string | sanitized `os.hostname()` | `[A-Za-z0-9._-]{1,64}`. Keep it stable across restarts: registering the same `(type, instanceId)` again replaces the old record |
| `displayName`, `description` | string | – | Shown in the console and to MCP clients |
| `maxConcurrentJobs` | number | `1` | Job slots, 1–256. The worker never holds more SQS messages than free slots |
| `maxInputBytes` | number | gateway default (65 536) | Advertised input limit |
| `extensions` | object | – | Namespaced manifest extensions, for example `{ "com.example.memory": { … } }` |
| `logger` | `Logger` | JSON lines on stderr | `{ debug, info, warn, error }(msg, fields?)` |
| `logLevel` | `"debug" \| "info" \| "warn" \| "error" \| "silent"` | `"info"` | Level of the default logger |
| `handleSignals` | boolean | `true` | On SIGTERM/SIGINT, drain and then `process.exit(0)`. A second signal exits at once (code 1) |
| `drainTimeoutMs` | number | `25000` | How long `stop()` waits for running jobs before aborting them |
| `requestTimeoutMs` | number | `30000` | Timeout of each Worker API request |
| `fetch`, `sqsTransport` | – | built in | For tests: replace HTTP and SQS |

Invalid options throw a `WorkerConfigError` at once.

### `worker.capability(descriptor, handler): Worker`

Declares a capability. Call it before `start()`. It is chainable. The descriptor is a
`CapabilityDescriptor` (protocol §4), and the SDK checks it right away against the manifest schema.
It also compiles `inputSchema` and `outputSchema` (JSON Schema draft 2020-12, Ajv). Any problem throws a
`WorkerConfigError` that names the capability and the field.

`handler(input, ctx)` returns (or resolves to) `{ output?, summary?, extensions? }`.

| `ctx` field | Meaning |
|---|---|
| `jobId`, `attempt` | The job, and its delivery attempt (1-based) as the gateway counts it |
| `deadline` | `Date`. The gateway expires the job after it |
| `signal` | `AbortSignal`. It aborts on **cancellation**, at the **deadline**, or on **shutdown**. `signal.reason` is a `JobAbortedError` whose `.reason` is `"cancelled"`, `"deadline"` or `"shutdown"`. Pass it to `fetch`, database drivers and so on |
| `priority`, `capability`, `capabilityVersion` | From the job |
| `requestedBy`, `traceId` | From the job context, when present |
| `logger` | The worker's logger |
| `progress(p?, message?)` | Reports progress (0..1, clamped) and/or a message, and renews the lease. It never throws |

What the SDK does with each outcome:

| Outcome | Result posted |
|---|---|
| Returns `{ output, summary }` | `succeeded`. The `summary` is cut to 1000 characters |
| Input fails `inputSchema` | `failed` `INVALID_INPUT` (not retryable). The handler is not called |
| Output fails `outputSchema` | `failed` `OUTPUT_SCHEMA_MISMATCH` (not retryable) |
| `summary` + `output` over 300 KB (307 200 bytes of JSON), or the gateway answers `413` | `failed` `OUTPUT_TOO_LARGE` (not retryable). The large body is never sent |
| Throws `new JobError(code, message, { retryable, details })` | `failed` with that error. `details` is dropped if the error would exceed 8 KB |
| Throws anything else | `failed` `HANDLER_ERROR`, retryable only if `execution.idempotent` is true |
| Aborted at the deadline and throws | `failed` `DEADLINE_EXCEEDED` (not retryable) |
| Aborted by shutdown and throws | `failed` `WORKER_SHUTDOWN`, retryable if idempotent |
| Cancelled | **No result** (the protocol forbids it). The message is deleted |
| Job for a capability this worker lacks | `failed` `UNKNOWN_CAPABILITY` (retryable: another instance may have it) |

After the gateway accepts a result, the SDK deletes the SQS message. If the gateway answers
`requeued: true`, it releases the message instead (`ChangeMessageVisibility 0`) so that it is
delivered again.

### `JobError`

```ts
new JobError(code: string, message: string, options?: { retryable?: boolean; details?: object; cause?: unknown })
```

`code` must be `UPPER_SNAKE_CASE`. `retryable` defaults to `false`. A retryable failure with
attempts left (`execution.maxAttempts`, default 3) puts the job back in the queue.

### `worker.start(): Promise<void>`

It builds the manifest, validates it locally, and registers. It retries `5xx`, `429` and network errors
a few times, and rejects with an `ApiError` (`status`, `code`) on other answers. For example, a token
that may not register this type gives `403 WORKER_TYPE_FORBIDDEN`. Once it resolves, the heartbeat and
both poll loops are running. Call it once.

### `worker.stop(reason?): Promise<void>`

Drains the worker. It stops both poll loops (aborting the long polls), lets running jobs finish, and
aborts those still running after `drainTimeoutMs`. It then waits up to 5 s for them to report,
deregisters, and emits `stopped`. It never rejects and is safe to call twice.

### Events

```ts
worker.on("registered", ({ workerId, accepted, rejected, reregistration }) => …);
worker.on("job:start", ({ jobId, capability, attempt, priority }) => …);
worker.on("job:done", ({ jobId, capability, durationMs, summary, output }) => …);
worker.on("job:failed", ({ jobId, capability, durationMs, error, requeued, posted }) => …);
worker.on("job:cancelled", ({ jobId, capability, durationMs }) => …);
worker.on("error", (err) => …);   // WorkerError: code, fatal
worker.on("stopped", ({ reason }) => …);
```

Every `error` is also logged, so you need no `error` listener. A missing listener does not crash
the process. Error codes:

- `CAPABILITY_REJECTED`: the gateway refused some capabilities (`err.data.rejected`).
- `UNAUTHORIZED` (`fatal: true`): the token was revoked. The worker stops.
- `FATAL` (`fatal: true`): re-registration failed for good. The worker stops.

### Other exports

- `ApiError`, `WorkerConfigError`, `WorkerError`, `JobAbortedError`
- `createJsonLogger(level)`, `silentLogger`
- `SDK_NAME`, `SDK_VERSION`, `PROTOCOL_VERSION`, `PROTOCOL_MAJOR`
- `MAX_RESULT_BYTES`, `MAX_ERROR_BYTES`, `MAX_SUMMARY_CHARS`, `DEFAULT_DRAIN_TIMEOUT_MS`
- The protocol types: `CapabilityDescriptor`, `JobMessage`, `WorkerManifest`, `WireJobError`, and others

---

## What the SDK does for you

- **Registration (§4).** The manifest is validated locally against the protocol schema before it is
  sent. `rejected[]` capabilities are logged and emitted as an error. The worker registers again on
  its own when a heartbeat returns `actions: ["reregister"]`, or when any call returns
  `404 WORKER_NOT_FOUND`.
- **Heartbeat (§5)** at the server's `heartbeatIntervalSeconds`. It sends `status`
  (`ready`/`busy`/`draining`) and `activeJobIds`. It aborts the jobs in `cancelledJobIds`, and starts a
  drain on `actions: ["drain"]`. It refreshes the AWS credentials when fewer than 5 minutes remain. On a
  `401` it stops polling and emits a fatal `error`.
- **Polling (§6).** Two long-poll loops run at the same time, one on the high queue and one on the
  normal queue. The normal loop pauses while the high loop's last receive returned messages. Straight
  after a receive that returned messages, the high loop's next receive is a short poll
  (`WaitTimeSeconds=0`). An empty high queue is therefore noticed at once, and normal jobs resume as
  soon as a high burst is drained, without waiting for a 20 s poll. Received messages are admitted high
  first. Any that find no free slot are released at once with visibility 0. An idle worker picks up a
  job of either priority within about one network round trip.
- **Jobs (§7).** `POST /start`: on `409` or `JOB_NOT_FOUND` the message is deleted and the job skipped.
  On `WORKER_NOT_FOUND` the message is kept and the worker re-registers. While the handler runs, the
  message's visibility is extended every 30 s (or every half visibility timeout, if that is shorter).
  The heartbeat keeps the 90 s lease alive.
- **Lease transfer on re-registration (§4).** When the worker registers again, for example after a
  `reregister` action or a `404 WORKER_NOT_FOUND`, the gateway transfers the leases of its running jobs
  to the new `workerId`. Jobs keep running. The new worker's heartbeats keep renewing their leases, and
  results may be posted under either ID. The SDK posts each job's progress and result under the ID that
  started it. Nothing is needed from you. The gateway side of this ships with TASK-007. Against an older
  gateway, a job running more than 90 s after a re-registration keeps its lease only through
  `ctx.progress()` calls.
- **Errors (§8).** `5xx`, `429` and network errors are retried with exponential backoff and full
  jitter, up to 30 s between tries. Other `4xx` answers are not retried.
- **No unhandled promise rejections.** Every background task catches and logs its errors.
- **Never logged:** tokens, AWS credentials, job inputs, job outputs.

## Deployment and shutdown

Checklist for a worker image:

- **git in the build stage.** A `github:` dependency needs `git` where `npm install` runs, and
  `node:*-slim` images do not include it. Run `apt-get update && apt-get install -y --no-install-recommends git ca-certificates`
  in the build stage only, or install the tag's tarball URL (see [Install](#install)).
- **Outbound only.** The worker calls the Worker API and SQS over HTTPS. It needs no inbound ports.
- **Run as a non-root user**, for example `USER node`.
- **A stable `instanceId`** (`LDM_INSTANCE_ID`, or a fixed hostname), so that a restart replaces the
  old worker record instead of adding a new one.
- **A stop grace period of 30 s** (see below).

With `handleSignals: true` (the default), SIGTERM or SIGINT calls `stop()` and then exits with code 0.
Give the container time to drain:

- `docker run --stop-timeout 30`
- `stop_grace_period: 30s` in Docker Compose
- `terminationGracePeriodSeconds: 30` in Kubernetes

Docker's default is 10 s. That is shorter than the 25 s drain, so Docker would kill jobs that are still
running. Set `handleSignals: false` to manage the process yourself, and call `worker.stop()`.

Handlers must honour `ctx.signal`. A job holds its slot until its handler settles. After the drain
timeout, the SDK aborts the remaining jobs and gives them 5 s to report before it deregisters anyway.

---

## Designing capabilities for voice + LLM use

The main MCP client is **Claude Duet**, a voice app. An LLM decides when to call your tool, from its
description alone, and the result is often **spoken aloud**. Design for that.

**Write the `description` for the model, not for people.** Say what the tool does, **when to use it**,
and when not to. Name the kinds of questions it answers. Mention any side effects. One to four
sentences is usually right. For example: *"Search long-term memory for facts, people, places and
past events relevant to a question. Use this before answering anything about the user's own history or
preferences."* Describe every input property in `inputSchema` (`description`, `enum`, `minimum` and
so on). The model reads those as well.

**Always return a `summary`.** It becomes the first text block of the MCP result, and a voice client
reads it out. Write one or two short, plain sentences, at most 1000 characters. The answer goes first.
Avoid markdown, tables, URLs, IDs and long lists. Put detail in `output` (structured, and validated
against `outputSchema` if you give one). Bad: `"Found 3 results: [{id: obs_9, …}]"`. Good: `"You
parked on level 3 of the Bay Street garage, near the elevators."`

**Keep outputs small.** `summary` + `output` together are limited to 300 KB. Capabilities that can
return a lot should take `limit` / `cursor` inputs and return a page.

**Set `effects` truthfully.** It is passed to MCP clients as hints, and clients use them to decide
whether to ask the user first.

| `effects` | Use for | MCP hints |
|---|---|---|
| `none` | pure computation | read-only |
| `read` | reads your data, changes nothing | read-only |
| `write` | creates or updates data | – |
| `destructive` | deletes or overwrites data, sends messages, spends money | destructive |

**Set `idempotent: true` only if running the job twice with the same input is safe.** A crashed or
restarted worker, or a retryable failure, can lead to the same job running again. The SDK also uses
`idempotent` to decide whether an unexpected exception is retryable.

**Choose sync vs async from how long a person will wait.**

- `sync` + `priority: "high"`: quick lookups the assistant needs before it can answer (under about 5 s).
  The gateway waits for the result, and high jobs jump the queue.
- `async` + `priority: "normal"`: long work (imports, indexing, reports). The gateway returns a
  job handle at once. The client can check with `gateway__get_job`. Call `ctx.progress()` so that the
  user hears where things stand.
- `auto`: it waits for a bounded window, then hands back a job handle. Use it when the duration varies.
- Make `expectedDurationMs` realistic. Set `timeoutMs` as the hard limit, counted from job creation
  (queue time included).

**Fail clearly.** Throw `JobError` with a stable code (`NOT_FOUND`, `UPSTREAM_UNAVAILABLE`, …) and a
message a person can understand. Mark it `retryable: true` only for temporary problems.

---

## Versioning policy

- **SDK major = protocol major.** SDK `1.y.z` speaks Worker Protocol `1.x`. The protocol version it
  sends is `1.0`.
- Minor releases add features in a backward-compatible way, for example new optional protocol fields
  from a protocol minor version. Patch releases fix bugs.
- A new protocol major brings a new SDK major. The gateway serves both majors during a migration
  window.
- Pin an exact tag (`#v1.0.1`). Upgrade on purpose.

## Releases

Releases are annotated git tags `vX.Y.Z`. **`main` never contains `dist/`.** It is in `.gitignore`.
`npm run release` (`scripts/release.sh`) runs the full validation on a clean `main`, then builds. It
makes a release commit that adds `dist/` as a child of `main`'s head, and pushes only the tag. Because
each tag contains the built files, installing a tag runs no build. There is no `prepare` script, so
installs also work with `--ignore-scripts` and from the tag's tarball URL.
`scripts/smoke-install.sh <spec>` installs a spec into a clean directory and imports it with both
ESM and CommonJS. CI runs it on the packed package.

## Development

```bash
npm install
npm run lint && npx tsc --noEmit && npm test && npm run build
```

- `npm test` runs the unit tests. They use a mocked Worker API (`fetch`) and an in-memory SQS
  transport.
- `npm run test:live` is skipped unless `LDM_API_URL` and `LDM_ADMIN_KEY` are set. It creates a worker
  token through the admin API, runs the echo example against the deployed gateway, drives jobs
  through `POST /v1/admin/jobs`, and revokes the token at the end. Pass the admin key only through
  the environment.
- `src/shared-types/index.ts` and `schemas/v1/` are verbatim copies of the orchestrator's canonical
  contracts. A test compares them when the orchestrator repo is checked out next to this one.

## License

MIT
