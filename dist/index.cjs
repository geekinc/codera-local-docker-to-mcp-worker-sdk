"use strict";
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));
var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);

// src/index.ts
var index_exports = {};
__export(index_exports, {
  ApiError: () => ApiError,
  DEFAULT_DRAIN_TIMEOUT_MS: () => DEFAULT_DRAIN_TIMEOUT_MS,
  JobAbortedError: () => JobAbortedError,
  JobError: () => JobError,
  MAX_ERROR_BYTES: () => MAX_ERROR_BYTES,
  MAX_RESULT_BYTES: () => MAX_RESULT_BYTES,
  MAX_SUMMARY_CHARS: () => MAX_SUMMARY_CHARS,
  PROTOCOL_MAJOR: () => PROTOCOL_MAJOR,
  PROTOCOL_VERSION: () => PROTOCOL_VERSION,
  SDK_NAME: () => SDK_NAME,
  SDK_VERSION: () => SDK_VERSION,
  Worker: () => Worker,
  WorkerConfigError: () => WorkerConfigError,
  WorkerError: () => WorkerError,
  awsSqsTransport: () => awsSqsTransport,
  createJsonLogger: () => createJsonLogger,
  createWorker: () => createWorker,
  silentLogger: () => silentLogger
});
module.exports = __toCommonJS(index_exports);

// src/worker.ts
var import_node_events = require("events");
var import_node_os = require("os");

// src/shared-types/index.ts
var PROTOCOL_VERSION = "1.0";
var PROTOCOL_MAJOR = 1;

// src/errors.ts
var CODE_RE = /^[A-Z][A-Z0-9_]*$/;
var JobError = class extends Error {
  name = "JobError";
  code;
  retryable;
  details;
  constructor(code, message, options = {}) {
    super(message, options.cause === void 0 ? void 0 : { cause: options.cause });
    if (!CODE_RE.test(code)) throw new TypeError(`JobError code must be UPPER_SNAKE_CASE, got "${code}"`);
    this.code = code;
    this.retryable = options.retryable === true;
    this.details = options.details;
  }
  /** The wire form posted in a failed result. */
  toWire() {
    const e = { code: this.code, message: this.message, retryable: this.retryable };
    if (this.details !== void 0) e.details = this.details;
    return e;
  }
};
var ApiError = class extends Error {
  name = "ApiError";
  /** HTTP status, or 0 for a network error / timeout. */
  status;
  /** Gateway error code (`WORKER_NOT_FOUND`, `JOB_NOT_STARTABLE`, …), `NETWORK_ERROR` or `HTTP_ERROR`. */
  code;
  /** The request path (never includes the token). */
  path;
  /** Seconds from a `Retry-After` header, when present. */
  retryAfterSeconds;
  constructor(status, code, message, path, retryAfterSeconds, cause) {
    super(`${path}: ${status || "network"} ${code}: ${message}`, cause === void 0 ? void 0 : { cause });
    this.status = status;
    this.code = code;
    this.path = path;
    this.retryAfterSeconds = retryAfterSeconds;
  }
  /** Protocol §8: retry 5xx, 429 and network errors; never other 4xx. */
  get transient() {
    return this.status === 0 || this.status === 429 || this.status >= 500;
  }
};
var WorkerConfigError = class extends Error {
  name = "WorkerConfigError";
};
var WorkerError = class extends Error {
  name = "WorkerError";
  code;
  fatal;
  data;
  constructor(code, message, opts = {}) {
    super(message, opts.cause === void 0 ? void 0 : { cause: opts.cause });
    this.code = code;
    this.fatal = opts.fatal === true;
    this.data = opts.data;
  }
};

// src/util.ts
var MAX_BACKOFF_MS = 3e4;
var BASE_BACKOFF_MS = 250;
function backoffDelay(attempt, random = Math.random) {
  const ceiling = Math.min(MAX_BACKOFF_MS, BASE_BACKOFF_MS * 2 ** Math.max(0, attempt));
  return Math.floor(random() * ceiling);
}
function sleep(ms, signal) {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve();
    const done = () => {
      clearTimeout(t);
      signal?.removeEventListener("abort", done);
      resolve();
    };
    const t = setTimeout(done, Math.max(0, ms));
    signal?.addEventListener("abort", done, { once: true });
  });
}
function anySignal(signals) {
  const ctl = new AbortController();
  const list = signals.filter((s) => s !== void 0);
  const cleanups = [];
  for (const s of list) {
    if (s.aborted) {
      ctl.abort(s.reason);
      break;
    }
    const on = () => ctl.abort(s.reason);
    s.addEventListener("abort", on, { once: true });
    cleanups.push(() => s.removeEventListener("abort", on));
  }
  return { signal: ctl.signal, dispose: () => cleanups.forEach((c) => c()) };
}
var Notifier = class {
  waiters = [];
  notify() {
    const w = this.waiters;
    this.waiters = [];
    for (const fn of w) fn();
  }
  wait(signal) {
    return new Promise((resolve) => {
      if (signal?.aborted) return resolve();
      const done = () => {
        signal?.removeEventListener("abort", done);
        resolve();
      };
      this.waiters.push(done);
      signal?.addEventListener("abort", done, { once: true });
    });
  }
  /** Wait until `cond()` is true or `signal` aborts. */
  async until(cond, signal) {
    while (!cond() && !signal?.aborted) await this.wait(signal);
  }
};
function jsonBytes(v) {
  return Buffer.byteLength(JSON.stringify(v ?? null), "utf8");
}
function errorMessage(err) {
  if (err instanceof Error) return err.message;
  return typeof err === "string" ? err : "unknown error";
}

// src/version.ts
var SDK_NAME = "@local-docker-to-mcp/worker-sdk";
var SDK_VERSION = "1.0.1";

// src/http.ts
var ApiClient = class {
  base;
  token;
  fetchImpl;
  logger;
  timeoutMs;
  random;
  constructor(opts) {
    this.base = opts.apiUrl.replace(/\/+$/, "");
    this.token = opts.token;
    this.fetchImpl = opts.fetch ?? ((input, init) => fetch(input, init));
    this.logger = opts.logger;
    this.timeoutMs = opts.requestTimeoutMs ?? 3e4;
    this.random = opts.random ?? Math.random;
  }
  /** POST `body` (JSON) to `path`; returns the envelope's `data` (undefined for 204). */
  async post(path, body, opts = {}) {
    const retries = opts.retries ?? 4;
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.once(path, body, opts.signal);
      } catch (err) {
        const e = err instanceof ApiError ? err : new ApiError(0, "NETWORK_ERROR", String(err), path, void 0, err);
        if (!e.transient || attempt >= retries || opts.signal?.aborted) throw e;
        let delay = backoffDelay(attempt, this.random);
        if (e.retryAfterSeconds !== void 0) delay = Math.min(MAX_BACKOFF_MS, Math.max(delay, e.retryAfterSeconds * 1e3));
        this.logger.debug("worker api retry", { path, status: e.status, code: e.code, attempt: attempt + 1, delayMs: delay });
        await sleep(delay, opts.signal);
        if (opts.signal?.aborted) throw e;
      }
    }
  }
  async once(path, body, signal) {
    const timeout = new AbortController();
    const timer = setTimeout(() => timeout.abort(new Error("request timed out")), this.timeoutMs);
    const combined = anySignal([signal, timeout.signal]);
    let res;
    try {
      res = await this.fetchImpl(`${this.base}${path}`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          accept: "application/json",
          authorization: `Bearer ${this.token}`,
          "user-agent": `${SDK_NAME}/${SDK_VERSION}`
        },
        body: body === void 0 ? void 0 : JSON.stringify(body),
        signal: combined.signal
      });
    } catch (err) {
      const msg = timeout.signal.aborted ? "request timed out" : err instanceof Error ? err.message : "fetch failed";
      throw new ApiError(0, "NETWORK_ERROR", msg, path, void 0, err);
    } finally {
      clearTimeout(timer);
      combined.dispose();
    }
    if (res.status === 204) return void 0;
    let json;
    try {
      const text = await res.text();
      json = text ? JSON.parse(text) : void 0;
    } catch {
      json = void 0;
    }
    const env = json && typeof json === "object" ? json : {};
    if (res.ok && env.ok === true) return env.data;
    const code = typeof env.error?.code === "string" ? env.error.code : "HTTP_ERROR";
    const message = typeof env.error?.message === "string" ? env.error.message : res.statusText || "request failed";
    const ra = Number(res.headers.get("retry-after"));
    throw new ApiError(res.ok ? 502 : res.status, code, message, path, Number.isFinite(ra) && ra > 0 ? ra : void 0);
  }
};

// src/logger.ts
var ORDER = { debug: 10, info: 20, warn: 30, error: 40, silent: 100 };
function createJsonLogger(level = "info", write = (l) => process.stderr.write(l)) {
  const min = ORDER[level] ?? ORDER.info;
  const log = (lvl) => (msg, fields) => {
    if (ORDER[lvl] < min) return;
    let line;
    try {
      line = JSON.stringify({ t: (/* @__PURE__ */ new Date()).toISOString(), level: lvl, sdk: "worker-sdk", msg, ...fields });
    } catch {
      line = JSON.stringify({ t: (/* @__PURE__ */ new Date()).toISOString(), level: lvl, sdk: "worker-sdk", msg });
    }
    write(`${line}
`);
  };
  return { debug: log("debug"), info: log("info"), warn: log("warn"), error: log("error") };
}
var silentLogger = { debug() {
}, info() {
}, warn() {
}, error() {
} };
function safeLogger(l) {
  const wrap = (fn) => (msg, fields) => {
    try {
      fn.call(l, msg, fields);
    } catch {
    }
  };
  return { debug: wrap(l.debug), info: wrap(l.info), warn: wrap(l.warn), error: wrap(l.error) };
}

// src/sqs.ts
var import_client_sqs = require("@aws-sdk/client-sqs");
var awsSqsTransport = ({ region, credentials }) => {
  const client = new import_client_sqs.SQSClient({
    region,
    // A provider: the SDK re-reads it when the cached identity is within
    // 5 minutes of `expiration`, which is when the worker refreshes it.
    credentials: async () => {
      const c = credentials();
      return {
        accessKeyId: c.accessKeyId,
        secretAccessKey: c.secretAccessKey,
        sessionToken: c.sessionToken,
        expiration: new Date(c.expiresAt)
      };
    }
  });
  return {
    async receive(queueUrl, maxMessages, waitTimeSeconds, signal) {
      const out = await client.send(
        new import_client_sqs.ReceiveMessageCommand({
          QueueUrl: queueUrl,
          MaxNumberOfMessages: Math.max(1, Math.min(10, Math.floor(maxMessages))),
          WaitTimeSeconds: Math.max(0, Math.min(20, Math.round(waitTimeSeconds)))
        }),
        { abortSignal: signal }
      );
      return (out.Messages ?? []).filter((m) => typeof m.ReceiptHandle === "string").map((m) => ({ body: m.Body ?? "", receiptHandle: m.ReceiptHandle, messageId: m.MessageId }));
    },
    async delete(queueUrl, receiptHandle) {
      await client.send(new import_client_sqs.DeleteMessageCommand({ QueueUrl: queueUrl, ReceiptHandle: receiptHandle }));
    },
    async changeVisibility(queueUrl, receiptHandle, visibilityTimeoutSeconds) {
      await client.send(
        new import_client_sqs.ChangeMessageVisibilityCommand({
          QueueUrl: queueUrl,
          ReceiptHandle: receiptHandle,
          VisibilityTimeout: Math.max(0, Math.min(43200, Math.ceil(visibilityTimeoutSeconds)))
        })
      );
    },
    destroy() {
      client.destroy();
    }
  };
};
function isCredentialError(err) {
  const name = err?.name;
  return typeof name === "string" && ["ExpiredToken", "ExpiredTokenException", "InvalidClientTokenId", "UnrecognizedClientException", "AccessDenied", "AccessDeniedException", "InvalidAccessKeyId", "SignatureDoesNotMatch"].includes(name);
}
function isAbortError(err) {
  const name = err?.name;
  return name === "AbortError";
}

// src/poller.ts
var PRIORITY_ORDER = { high: 0, normal: 1 };
var Poller = class {
  constructor(deps) {
    this.deps = deps;
  }
  deps;
  stopped = false;
  abort = new AbortController();
  /** Whether the high loop's last receive returned messages (§6: normal pauses meanwhile). */
  highHasWork = false;
  pending = [];
  admitScheduled = false;
  loops = [];
  releases = Promise.resolve();
  /** Free slots for a new receive: slots minus running jobs minus messages awaiting admission. */
  freeSlots() {
    return this.deps.maxSlots - this.deps.activeCount() - this.pending.length;
  }
  /** For tests and diagnostics. */
  get highLoopHasWork() {
    return this.highHasWork;
  }
  start() {
    if (this.loops.length) return;
    this.loops = [this.loop("high"), this.loop("normal")];
  }
  /** Stop both loops (aborting their long polls) and release anything not yet admitted. */
  async stop() {
    if (!this.stopped) {
      this.stopped = true;
      this.abort.abort();
      this.deps.notifier.notify();
    }
    await Promise.allSettled(this.loops);
    if (this.pending.length) this.admitPending();
    await this.releases;
  }
  ready(priority) {
    if (!this.deps.canAdmit() || !this.deps.session()) return false;
    if (this.freeSlots() <= 0) return false;
    return priority === "high" || !this.highHasWork;
  }
  async loop(priority) {
    let failures = 0;
    while (!this.stopped) {
      await this.deps.notifier.until(() => this.stopped || this.ready(priority), this.abort.signal);
      if (this.stopped) break;
      const session = this.deps.session();
      if (!session) continue;
      const max = Math.min(10, this.freeSlots());
      if (max <= 0) continue;
      let messages;
      try {
        const wait = priority === "high" && this.highHasWork ? 0 : session.waitTimeSeconds;
        messages = await session.transport.receive(session.queues[priority], max, wait, this.abort.signal);
      } catch (err) {
        if (this.stopped) break;
        if (isAbortError(err)) continue;
        failures++;
        this.deps.logger.warn("sqs receive failed", { queue: priority, error: err?.name ?? errorMessage(err), failures });
        try {
          this.deps.onReceiveError(priority, err);
        } catch {
        }
        await sleep(backoffDelay(failures, this.deps.random), this.abort.signal);
        continue;
      }
      failures = 0;
      if (priority === "high") this.highHasWork = messages.length > 0;
      if (messages.length) this.enqueue(priority, session, messages);
      this.deps.notifier.notify();
    }
  }
  enqueue(priority, session, messages) {
    for (const message of messages) {
      this.pending.push({ priority, queueUrl: session.queues[priority], message, transport: session.transport });
    }
    if (!this.admitScheduled) {
      this.admitScheduled = true;
      setImmediate(() => this.admitPending());
    }
  }
  admitPending() {
    this.admitScheduled = false;
    const batch = this.pending.splice(0);
    if (!batch.length) return;
    batch.sort((a, b) => PRIORITY_ORDER[a.priority] - PRIORITY_ORDER[b.priority]);
    const overflow = [];
    for (const r of batch) {
      if (!this.stopped && this.deps.canAdmit() && this.deps.activeCount() < this.deps.maxSlots) {
        try {
          this.deps.admit(r);
        } catch (err) {
          this.deps.logger.error("admit failed", { error: errorMessage(err) });
          overflow.push(r);
        }
      } else {
        overflow.push(r);
      }
    }
    if (overflow.length) {
      overflow.sort((a, b) => PRIORITY_ORDER[b.priority] - PRIORITY_ORDER[a.priority]);
      this.deps.logger.debug("releasing messages without a free slot", { count: overflow.length });
      this.releases = this.releases.then(async () => {
        for (const r of overflow) {
          try {
            await r.transport.changeVisibility(r.queueUrl, r.message.receiptHandle, 0);
          } catch (err) {
            this.deps.logger.warn("release of a message failed", { queue: r.priority, error: err?.name ?? errorMessage(err) });
          }
        }
      });
    }
    this.deps.notifier.notify();
  }
};

// src/validation.ts
var import__ = __toESM(require("ajv/dist/2020.js"), 1);
var import_ajv_formats = __toESM(require("ajv-formats"), 1);

// schemas/v1/job-message.schema.json
var job_message_schema_default = {
  $schema: "https://json-schema.org/draft/2020-12/schema",
  $id: "https://local-docker-to-mcp/schemas/v1/job-message.schema.json",
  title: "JobMessage",
  description: "The SQS message body a worker receives. See docs/WORKER_PROTOCOL.md \xA77.",
  type: "object",
  required: ["protocolVersion", "jobId", "workerType", "capability", "capabilityVersion", "priority", "input", "createdAt", "deadlineAt", "attempt"],
  properties: {
    protocolVersion: { type: "string", pattern: "^1\\.[0-9]+$" },
    jobId: { type: "string", pattern: "^job_[0-9A-HJKMNP-TV-Z]{26}$" },
    workerType: { type: "string" },
    capability: { type: "string" },
    capabilityVersion: { type: "string" },
    priority: { type: "string" },
    input: { type: "object" },
    createdAt: { type: "string", format: "date-time" },
    deadlineAt: { type: "string", format: "date-time" },
    attempt: { type: "integer", minimum: 1 },
    context: {
      type: "object",
      properties: {
        requestedBy: { type: "string" },
        traceId: { type: "string" }
      }
    },
    extensions: { type: "object", additionalProperties: { type: "object" } }
  }
};

// schemas/v1/job-result.schema.json
var job_result_schema_default = {
  $schema: "https://json-schema.org/draft/2020-12/schema",
  $id: "https://local-docker-to-mcp/schemas/v1/job-result.schema.json",
  title: "JobResult",
  description: "Body of POST /v1/jobs/{jobId}/result. See docs/WORKER_PROTOCOL.md \xA77. summary + output \u2264 300 KB serialized.",
  type: "object",
  required: [
    "protocolVersion",
    "workerId",
    "status"
  ],
  properties: {
    protocolVersion: {
      type: "string",
      pattern: "^1\\.[0-9]+$"
    },
    workerId: {
      type: "string",
      pattern: "^wkr_"
    },
    status: {
      enum: [
        "succeeded",
        "failed"
      ]
    },
    summary: {
      type: "string",
      maxLength: 1e3
    },
    output: {},
    error: {
      type: "object",
      required: [
        "code",
        "message"
      ],
      properties: {
        code: {
          type: "string",
          pattern: "^[A-Z][A-Z0-9_]*$"
        },
        message: {
          type: "string"
        },
        retryable: {
          type: "boolean",
          default: false
        },
        details: {
          type: "object"
        }
      }
    },
    extensions: {
      type: "object",
      additionalProperties: {
        type: "object"
      }
    }
  },
  allOf: [
    {
      if: {
        properties: {
          status: {
            const: "failed"
          }
        }
      },
      then: {
        required: [
          "error"
        ]
      }
    }
  ]
};

// schemas/v1/worker-manifest.schema.json
var worker_manifest_schema_default = {
  $schema: "https://json-schema.org/draft/2020-12/schema",
  $id: "https://local-docker-to-mcp/schemas/v1/worker-manifest.schema.json",
  title: "WorkerManifest",
  description: "Sent by a worker to POST /v1/workers/register. See docs/WORKER_PROTOCOL.md \xA74. Unknown properties are allowed and ignored (tolerant reader).",
  type: "object",
  required: ["protocolVersion", "worker", "capabilities"],
  properties: {
    protocolVersion: { type: "string", pattern: "^1\\.[0-9]+$" },
    worker: {
      type: "object",
      required: ["type", "instanceId", "version"],
      properties: {
        type: { type: "string", pattern: "^[a-z][a-z0-9-]{0,22}[a-z0-9]$", not: { const: "gateway" } },
        instanceId: { type: "string", pattern: "^[A-Za-z0-9._-]{1,64}$" },
        version: { type: "string", minLength: 1, maxLength: 64 },
        displayName: { type: "string", maxLength: 100 },
        description: { type: "string", maxLength: 2e3 }
      }
    },
    sdk: {
      type: "object",
      required: ["name", "version"],
      properties: { name: { type: "string" }, version: { type: "string" } }
    },
    capabilities: {
      type: "array",
      minItems: 1,
      maxItems: 100,
      items: { $ref: "#/$defs/capability" }
    },
    limits: {
      type: "object",
      properties: {
        maxConcurrentJobs: { type: "integer", minimum: 1, maximum: 256, default: 1 },
        maxInputBytes: { type: "integer", minimum: 1, maximum: 65536, default: 65536 }
      }
    },
    extensions: { $ref: "#/$defs/extensions" }
  },
  $defs: {
    extensions: {
      type: "object",
      description: "Namespaced (reverse-DNS or vendor) keys; opaque to the gateway.",
      additionalProperties: { type: "object" }
    },
    capability: {
      type: "object",
      required: ["name", "version", "description", "inputSchema", "execution", "effects"],
      properties: {
        name: { type: "string", pattern: "^[a-z][a-z0-9_]{0,35}$" },
        version: { type: "string", pattern: "^[0-9]+\\.[0-9]+\\.[0-9]+([-+].*)?$" },
        title: { type: "string", maxLength: 100 },
        description: { type: "string", minLength: 1, maxLength: 4e3 },
        inputSchema: {
          type: "object",
          required: ["type"],
          properties: { type: { const: "object" } }
        },
        outputSchema: { type: "object" },
        execution: {
          type: "object",
          required: ["mode", "expectedDurationMs", "timeoutMs", "priority"],
          properties: {
            mode: { type: "string", description: "sync | async | auto; unknown values are treated as auto", examples: ["sync", "async", "auto"] },
            expectedDurationMs: { type: "integer", minimum: 0 },
            timeoutMs: { type: "integer", minimum: 1e3, maximum: 864e5 },
            priority: { type: "string", description: "high | normal; unknown values are treated as normal", examples: ["high", "normal"] },
            idempotent: { type: "boolean", default: false },
            maxAttempts: { type: "integer", minimum: 1, maximum: 5, default: 3 }
          }
        },
        effects: { type: "string", description: "none | read | write | destructive; unknown values are treated as write", examples: ["none", "read", "write", "destructive"] },
        extensions: { $ref: "#/$defs/extensions" }
      }
    }
  }
};

// src/validation.ts
var Ajv2020 = import__.default.default ?? import__.default;
var addFormats = import_ajv_formats.default.default ?? import_ajv_formats.default;
function newAjv() {
  const ajv = new Ajv2020({ strict: false, allErrors: false, validateFormats: true });
  addFormats(ajv);
  return ajv;
}
var REASON_MAX = 300;
function describeErrors(errors) {
  const e = errors?.[0];
  if (!e) return "invalid";
  let text = `${e.instancePath || "(root)"} ${e.message ?? "is invalid"}`;
  if (e.keyword === "additionalProperties" && e.params && "additionalProperty" in e.params) {
    text += `: ${String(e.params.additionalProperty)}`;
  }
  return text.length > REASON_MAX ? `${text.slice(0, REASON_MAX - 1)}\u2026` : text;
}
function run(fn, data) {
  return fn(data) ? { valid: true } : { valid: false, reason: describeErrors(fn.errors) };
}
var protocolAjv = newAjv();
var manifestFn = protocolAjv.compile(worker_manifest_schema_default);
var capabilityFn = protocolAjv.getSchema(`${worker_manifest_schema_default.$id}#/$defs/capability`);
var jobMessageFn = protocolAjv.compile(job_message_schema_default);
var jobResultFn = protocolAjv.compile(job_result_schema_default);
var validateManifest = (m) => run(manifestFn, m);
var validateCapabilityShape = (c) => run(capabilityFn, c);
var validateJobResult = (r) => run(jobResultFn, r);
function compileSchema(schema) {
  const fn = newAjv().compile(schema);
  return (data) => run(fn, data);
}

// src/worker.ts
var MAX_RESULT_BYTES = 307200;
var MAX_ERROR_BYTES = 8192;
var MAX_SUMMARY_CHARS = 1e3;
var CREDENTIAL_REFRESH_MARGIN_MS = 5 * 6e4;
var VISIBILITY_EXTEND_INTERVAL_MS = 3e4;
var DEFAULT_DRAIN_TIMEOUT_MS = 25e3;
var SHUTDOWN_GRACE_MS = 5e3;
var JOB_ID_RE = /^job_[0-9A-HJKMNP-TV-Z]{26}$/;
var WORKER_TYPE_RE = /^[a-z][a-z0-9-]{0,22}[a-z0-9]$/;
var INSTANCE_ID_RE = /^[A-Za-z0-9._-]{1,64}$/;
var JobAbortedError = class extends Error {
  constructor(reason) {
    super(
      reason === "cancelled" ? "The job was cancelled" : reason === "deadline" ? "The job's deadline passed" : "The worker is shutting down"
    );
    this.reason = reason;
  }
  reason;
  name = "JobAbortedError";
};
function defaultInstanceId() {
  const id = (0, import_node_os.hostname)().replace(/[^A-Za-z0-9._-]/g, "-").slice(0, 64);
  return id || "worker";
}
function truncateChars(s, max) {
  const chars = [...s];
  return chars.length <= max ? s : `${chars.slice(0, max - 1).join("")}\u2026`;
}
var failure = (code, message, retryable, details) => ({
  status: "failed",
  error: { code, message: truncateChars(message, 1e3), retryable, ...details ? { details } : {} }
});
var Worker = class extends import_node_events.EventEmitter {
  type;
  instanceId;
  maxConcurrentJobs;
  opts;
  log;
  api;
  transportFactory;
  caps = /* @__PURE__ */ new Map();
  active = /* @__PURE__ */ new Map();
  notifier = new Notifier();
  lifecycle = new AbortController();
  heartbeatStop = new AbortController();
  nextKey = 1;
  state = "idle";
  manifest;
  session;
  transport;
  poller;
  heartbeatLoopDone;
  reregistering;
  refreshing;
  startPromise;
  stopPromise;
  fatalError;
  signalHandler;
  signalCount = 0;
  metrics = { jobsCompleted: 0, jobsFailed: 0, jobsCancelled: 0 };
  constructor(opts) {
    super();
    if (!opts || typeof opts !== "object") throw new WorkerConfigError("createWorker(options) requires an options object");
    if (typeof opts.apiUrl !== "string" || !/^https?:\/\/[^\s]+$/.test(opts.apiUrl)) {
      throw new WorkerConfigError("apiUrl must be the Worker API base URL (https://\u2026)");
    }
    if (typeof opts.token !== "string" || opts.token.trim() === "") throw new WorkerConfigError("token is required (a worker token, ldm_wkr_\u2026)");
    if (typeof opts.type !== "string" || !WORKER_TYPE_RE.test(opts.type) || opts.type === "gateway") {
      throw new WorkerConfigError(`type must match ${WORKER_TYPE_RE} and not be "gateway"; got ${JSON.stringify(opts.type)}`);
    }
    if (typeof opts.version !== "string" || opts.version.length < 1 || opts.version.length > 64) {
      throw new WorkerConfigError("version is required (1-64 characters)");
    }
    const instanceId = opts.instanceId ?? defaultInstanceId();
    if (!INSTANCE_ID_RE.test(instanceId)) throw new WorkerConfigError(`instanceId must match ${INSTANCE_ID_RE}; got ${JSON.stringify(instanceId)}`);
    const max = opts.maxConcurrentJobs ?? 1;
    if (!Number.isInteger(max) || max < 1 || max > 256) throw new WorkerConfigError("maxConcurrentJobs must be an integer in 1..256");
    if (opts.drainTimeoutMs !== void 0 && !(opts.drainTimeoutMs >= 0)) throw new WorkerConfigError("drainTimeoutMs must be \u2265 0");
    this.opts = opts;
    this.type = opts.type;
    this.instanceId = instanceId;
    this.maxConcurrentJobs = max;
    this.log = safeLogger(opts.logger ?? createJsonLogger(opts.logLevel ?? "info"));
    this.api = new ApiClient({ apiUrl: opts.apiUrl, token: opts.token, fetch: opts.fetch, logger: this.log, requestTimeoutMs: opts.requestTimeoutMs });
    this.transportFactory = opts.sqsTransport ?? awsSqsTransport;
  }
  /** The gateway-assigned worker ID, once registered. */
  get workerId() {
    return this.session?.workerId;
  }
  /** Number of jobs currently running. */
  get activeJobs() {
    return this.active.size;
  }
  /**
   * Declare a capability and its handler. Call before `start()`. The
   * descriptor is checked against the manifest schema at once, and its input
   * and output schemas are compiled; problems throw a {@link WorkerConfigError}.
   */
  capability(descriptor, handler) {
    if (this.state !== "idle") throw new WorkerConfigError("capability() must be called before start()");
    if (typeof handler !== "function") throw new WorkerConfigError("capability(descriptor, handler): handler must be a function");
    const name = descriptor?.name;
    const label = typeof name === "string" ? name : "(unnamed)";
    const shape = validateCapabilityShape(descriptor);
    if (!shape.valid) throw new WorkerConfigError(`capability "${label}" is invalid: ${shape.reason}`);
    if (this.caps.has(descriptor.name)) throw new WorkerConfigError(`capability "${label}" is declared twice`);
    const compile = (field) => {
      const schema = descriptor[field];
      if (schema === void 0) return void 0;
      try {
        return compileSchema(schema);
      } catch (err) {
        throw new WorkerConfigError(`capability "${label}": ${field} does not compile: ${errorMessage(err)}`);
      }
    };
    const validateInput = compile("inputSchema");
    if (!validateInput) throw new WorkerConfigError(`capability "${label}": inputSchema is required`);
    this.caps.set(descriptor.name, {
      // A detached copy: later changes to the caller's object do not change the manifest.
      descriptor: JSON.parse(JSON.stringify(descriptor)),
      handler,
      validateInput,
      validateOutput: compile("outputSchema")
    });
    return this;
  }
  /** The registration manifest built from the options and declared capabilities. */
  buildManifest() {
    if (this.caps.size === 0) throw new WorkerConfigError("declare at least one capability before start()");
    const o = this.opts;
    const worker = { type: o.type, instanceId: this.instanceId, version: o.version };
    if (o.displayName !== void 0) worker.displayName = o.displayName;
    if (o.description !== void 0) worker.description = o.description;
    const manifest = {
      protocolVersion: PROTOCOL_VERSION,
      worker,
      sdk: { name: SDK_NAME, version: SDK_VERSION },
      capabilities: [...this.caps.values()].map((c) => c.descriptor),
      limits: { maxConcurrentJobs: this.maxConcurrentJobs, ...o.maxInputBytes !== void 0 ? { maxInputBytes: o.maxInputBytes } : {} }
    };
    if (o.extensions !== void 0) manifest.extensions = o.extensions;
    const v = validateManifest(manifest);
    if (!v.valid) throw new WorkerConfigError(`the worker manifest is invalid: ${v.reason}`);
    return manifest;
  }
  /** Register and start polling. Resolves once registered and polling; rejects if registration fails. */
  start() {
    if (this.state !== "idle") return Promise.reject(new WorkerConfigError("start() may be called only once"));
    this.state = "starting";
    this.startPromise = this.doStart();
    return this.startPromise;
  }
  /** Drain: stop polling, let in-flight jobs finish (abort them after `drainTimeoutMs`), deregister. Never rejects. */
  stop(reason = "shutdown") {
    this.stopPromise ??= this.doStop(reason).catch((err) => {
      this.log.error("stop failed", { error: errorMessage(err) });
    });
    return this.stopPromise;
  }
  // --- lifecycle ------------------------------------------------------------
  async doStart() {
    try {
      this.manifest = this.buildManifest();
      await this.register(false, 6);
    } catch (err) {
      this.state = "stopped";
      this.lifecycle.abort();
      throw err;
    }
    this.state = "running";
    this.poller = new Poller({
      maxSlots: this.maxConcurrentJobs,
      activeCount: () => this.active.size,
      session: () => this.session && this.transport && !this.reregistering ? { transport: this.transport, queues: this.session.queues, waitTimeSeconds: this.session.maxLongPollSeconds } : void 0,
      canAdmit: () => this.state === "running" && !this.reregistering && !this.fatalError,
      admit: (r) => this.admit(r),
      onReceiveError: (_p, err) => {
        if (isCredentialError(err)) void this.refreshCredentials(true);
      },
      notifier: this.notifier,
      logger: this.log
    });
    this.heartbeatLoopDone = this.heartbeatLoop();
    this.poller.start();
    this.installSignalHandlers();
    this.log.info("worker started", { type: this.type, instanceId: this.instanceId, workerId: this.session?.workerId, maxConcurrentJobs: this.maxConcurrentJobs });
  }
  async doStop(reason) {
    if (this.startPromise) await this.startPromise.catch(() => void 0);
    if (this.state === "idle" || this.state === "stopped") {
      this.state = "stopped";
      this.removeSignalHandlers();
      return;
    }
    this.state = "stopping";
    this.log.info("worker stopping", { reason, activeJobs: this.active.size });
    this.lifecycle.abort();
    this.notifier.notify();
    await this.poller?.stop();
    const drainMs = this.fatalError ? 0 : this.opts.drainTimeoutMs ?? DEFAULT_DRAIN_TIMEOUT_MS;
    if (!await this.waitIdle(drainMs)) {
      this.log.warn("drain timeout: aborting in-flight jobs", { activeJobs: this.active.size });
      for (const job of this.active.values()) job.abort.abort(new JobAbortedError("shutdown"));
      if (!await this.waitIdle(SHUTDOWN_GRACE_MS)) this.log.warn("jobs still running after abort; deregistering anyway", { activeJobs: this.active.size });
    }
    this.heartbeatStop.abort();
    await this.heartbeatLoopDone;
    if (this.session && !this.fatalError) {
      try {
        await this.api.post(`/v1/workers/${this.session.workerId}/deregister`, { reason: truncateChars(reason, 200) }, { retries: 1 });
      } catch (err) {
        this.log.warn("deregister failed", { error: errorMessage(err) });
      }
    }
    this.removeSignalHandlers();
    try {
      this.transport?.destroy?.();
    } catch {
    }
    this.state = "stopped";
    this.log.info("worker stopped", { reason });
    this.safeEmit("stopped", { reason });
  }
  /** Wait until no job is active, at most `ms`. True when idle. */
  async waitIdle(ms) {
    if (this.active.size === 0) return true;
    if (ms <= 0) return false;
    const timeout = new AbortController();
    const timer = setTimeout(() => timeout.abort(), ms);
    try {
      await this.notifier.until(() => this.active.size === 0, timeout.signal);
    } finally {
      clearTimeout(timer);
    }
    return this.active.size === 0;
  }
  installSignalHandlers() {
    if (this.opts.handleSignals === false) return;
    this.signalHandler = (sig) => {
      this.signalCount++;
      if (this.signalCount > 1) {
        this.log.warn("second signal: exiting without waiting for the drain", { signal: sig });
        process.exit(1);
      }
      this.log.info("signal received: draining", { signal: sig });
      void this.stop(sig).then(() => process.exit(0));
    };
    process.on("SIGTERM", this.signalHandler);
    process.on("SIGINT", this.signalHandler);
  }
  removeSignalHandlers() {
    if (!this.signalHandler) return;
    process.off("SIGTERM", this.signalHandler);
    process.off("SIGINT", this.signalHandler);
    this.signalHandler = void 0;
  }
  /** The token was revoked (401) or the worker cannot run any more: stop and report. */
  fatal(err) {
    if (this.fatalError) return;
    this.fatalError = err;
    this.emitError(new WorkerError(err instanceof ApiError && err.status === 401 ? "UNAUTHORIZED" : "FATAL", `worker stopped: ${err.message}`, { fatal: true, cause: err }));
    void this.stop("fatal");
  }
  emitError(err) {
    this.log.error(err.message, { code: err.code, fatal: err.fatal });
    if (this.listenerCount("error") > 0) this.safeEmit("error", err);
  }
  safeEmit(event, ...args) {
    try {
      this.emit(event, ...args);
    } catch (err) {
      this.log.error("event listener threw", { event, error: errorMessage(err) });
    }
  }
  // --- registration -----------------------------------------------------------
  async register(reregistration, retries) {
    const manifest = this.manifest;
    const reg = await this.api.post("/v1/workers/register", manifest, { retries, signal: this.lifecycle.signal });
    this.session = {
      workerId: reg.workerId,
      queues: reg.queues,
      region: reg.region,
      credentials: reg.credentials,
      heartbeatIntervalSeconds: reg.heartbeatIntervalSeconds > 0 ? reg.heartbeatIntervalSeconds : 30,
      visibilityTimeoutSeconds: reg.visibilityTimeoutSeconds > 0 ? reg.visibilityTimeoutSeconds : 60,
      maxLongPollSeconds: Number.isFinite(reg.maxLongPollSeconds) && reg.maxLongPollSeconds >= 0 ? Math.min(20, reg.maxLongPollSeconds) : 20
    };
    this.transport ??= this.transportFactory({ region: reg.region, credentials: () => this.session.credentials });
    const rejected = Array.isArray(reg.rejected) ? reg.rejected : [];
    const accepted = Array.isArray(reg.accepted) ? reg.accepted : [];
    this.log.info(reregistration ? "re-registered" : "registered", { workerId: reg.workerId, accepted, rejected: rejected.map((r) => r.name) });
    if (rejected.length) {
      this.emitError(
        new WorkerError("CAPABILITY_REJECTED", `the gateway rejected ${rejected.length} capability(ies): ${rejected.map((r) => `${r.name} (${r.reason})`).join("; ")}`, {
          data: { rejected }
        })
      );
    }
    this.safeEmit("registered", { workerId: reg.workerId, accepted, rejected, reregistration });
    this.notifier.notify();
  }
  /** Register again (heartbeat `reregister` action or 404 WORKER_NOT_FOUND). Single-flight. */
  reregister(why) {
    if (this.state !== "running" || this.fatalError) return Promise.resolve();
    if (this.reregistering) return this.reregistering;
    this.log.warn("re-registering", { reason: why });
    this.reregistering = this.register(true, Infinity).catch((err) => {
      if (this.lifecycle.signal.aborted) return;
      this.fatal(err instanceof Error ? err : new Error(String(err)));
    }).finally(() => {
      this.reregistering = void 0;
      this.notifier.notify();
    });
    this.notifier.notify();
    return this.reregistering;
  }
  /** Classify a failed Worker API call made with the current session. */
  onApiFailure(err, what) {
    if (this.lifecycle.signal.aborted && this.state !== "running") return;
    if (err instanceof ApiError) {
      if (err.status === 401) return this.fatal(err);
      if (err.code === "WORKER_NOT_FOUND") {
        void this.reregister(`${what}: WORKER_NOT_FOUND`);
        return;
      }
    }
    this.log.warn(`${what} failed`, { error: errorMessage(err) });
  }
  // --- heartbeat + credentials --------------------------------------------------
  async heartbeatLoop() {
    const signal = this.heartbeatStop.signal;
    while (!signal.aborted) {
      await sleep((this.session?.heartbeatIntervalSeconds ?? 30) * 1e3, signal);
      if (signal.aborted) break;
      try {
        await this.heartbeatOnce();
      } catch (err) {
        this.log.error("heartbeat tick failed", { error: errorMessage(err) });
      }
    }
  }
  runtimeStatus() {
    if (this.state === "stopping") return "draining";
    return this.active.size >= this.maxConcurrentJobs ? "busy" : "ready";
  }
  activeJobIds() {
    const ids = /* @__PURE__ */ new Set();
    for (const j of this.active.values()) if (j.jobId) ids.add(j.jobId);
    return [...ids];
  }
  async heartbeatOnce() {
    const s = this.session;
    if (!s || this.reregistering || this.fatalError) return;
    try {
      const hb = await this.api.post(
        `/v1/workers/${s.workerId}/heartbeat`,
        { protocolVersion: PROTOCOL_VERSION, status: this.runtimeStatus(), activeJobIds: this.activeJobIds(), metrics: { ...this.metrics, activeJobs: this.active.size } },
        { retries: 2, signal: this.heartbeatStop.signal }
      );
      for (const id of hb?.cancelledJobIds ?? []) this.cancelJob(id);
      const actions = Array.isArray(hb?.actions) ? hb.actions : [];
      if (actions.includes("reregister")) void this.reregister("heartbeat action");
      if (actions.includes("drain")) {
        this.log.info("gateway asked this worker to drain");
        void this.stop("drain");
      }
    } catch (err) {
      if (this.heartbeatStop.signal.aborted) return;
      this.onApiFailure(err, "heartbeat");
    }
    await this.refreshCredentials(false);
  }
  /** Refresh the AWS credentials when fewer than 5 minutes remain (or now, if `force`). Single-flight; never throws. */
  refreshCredentials(force) {
    if (this.refreshing) return this.refreshing;
    const s = this.session;
    if (!s || this.reregistering || this.fatalError) return Promise.resolve();
    const remaining = Date.parse(s.credentials.expiresAt) - Date.now();
    if (!force && Number.isFinite(remaining) && remaining >= CREDENTIAL_REFRESH_MARGIN_MS) return Promise.resolve();
    this.refreshing = (async () => {
      try {
        const res = await this.api.post(`/v1/workers/${s.workerId}/credentials`, void 0, { retries: 2, signal: this.heartbeatStop.signal });
        if (res?.credentials && this.session === s) {
          s.credentials = res.credentials;
          this.log.info("credentials refreshed", { expiresAt: res.credentials.expiresAt });
        }
      } catch (err) {
        if (!this.heartbeatStop.signal.aborted) this.onApiFailure(err, "credential refresh");
      }
    })().finally(() => {
      this.refreshing = void 0;
    });
    return this.refreshing;
  }
  cancelJob(jobId) {
    for (const j of this.active.values()) {
      if (j.jobId === jobId && !j.abort.signal.aborted) {
        this.log.info("job cancelled by the gateway", { jobId });
        j.abort.abort(new JobAbortedError("cancelled"));
      }
    }
  }
  // --- jobs -----------------------------------------------------------------------
  admit(r) {
    const key = this.nextKey++;
    const job = {
      key,
      priority: r.priority,
      queueUrl: r.queueUrl,
      receiptHandle: r.message.receiptHandle,
      transport: r.transport,
      abort: new AbortController(),
      done: Promise.resolve()
    };
    this.active.set(key, job);
    job.done = this.runJob(job, r.message.body).catch((err) => this.log.error("job runner failed", { jobId: job.jobId, error: errorMessage(err) })).finally(() => {
      this.active.delete(key);
      this.notifier.notify();
    });
  }
  async deleteMessage(job) {
    try {
      await job.transport.delete(job.queueUrl, job.receiptHandle);
    } catch (err) {
      this.log.warn("sqs delete failed", { jobId: job.jobId, error: err?.name ?? errorMessage(err) });
    }
  }
  async releaseMessage(job) {
    try {
      await job.transport.changeVisibility(job.queueUrl, job.receiptHandle, 0);
    } catch (err) {
      this.log.warn("sqs release failed", { jobId: job.jobId, error: err?.name ?? errorMessage(err) });
    }
  }
  async runJob(job, body) {
    const session = this.session;
    const workerId = session.workerId;
    let parsed;
    try {
      parsed = JSON.parse(body);
    } catch {
      parsed = void 0;
    }
    if (!parsed || typeof parsed.jobId !== "string" || !JOB_ID_RE.test(parsed.jobId)) {
      this.log.warn("dropping a message that is not a job message", { queue: job.priority });
      await this.deleteMessage(job);
      return;
    }
    const jobId = parsed.jobId;
    job.jobId = jobId;
    let started;
    try {
      started = await this.api.post(`/v1/jobs/${jobId}/start`, { workerId, attempt: Number.isInteger(parsed.attempt) ? parsed.attempt : 1 }, { retries: 4 });
    } catch (err) {
      if (err instanceof ApiError && (err.status === 409 || err.code === "JOB_NOT_FOUND")) {
        this.log.info("job not startable: skipping", { jobId, code: err.code });
        await this.deleteMessage(job);
        return;
      }
      if (err instanceof ApiError && (err.code === "WORKER_NOT_FOUND" || err.status === 401)) await this.releaseMessage(job);
      this.onApiFailure(err, "job start");
      return;
    }
    const msg = started?.job && typeof started.job === "object" ? started.job : parsed;
    await this.execute(job, msg, workerId, session);
  }
  async execute(job, msg, workerId, session) {
    const jobId = msg.jobId;
    const cap = this.caps.get(msg.capability);
    const base = { jobId, capability: msg.capability, attempt: msg.attempt, priority: job.priority };
    const startedAt = Date.now();
    this.safeEmit("job:start", base);
    const visibility = session.visibilityTimeoutSeconds;
    const extendEvery = Math.max(50, Math.min(VISIBILITY_EXTEND_INTERVAL_MS, visibility * 1e3 / 2));
    const extender = setInterval(() => {
      job.transport.changeVisibility(job.queueUrl, job.receiptHandle, visibility).catch((err) => {
        this.log.warn("visibility extension failed", { jobId, error: err?.name ?? errorMessage(err) });
      });
    }, extendEvery);
    const deadline = new Date(msg.deadlineAt);
    const untilDeadline = deadline.getTime() - Date.now();
    const deadlineTimer = Number.isFinite(untilDeadline) ? setTimeout(() => job.abort.abort(new JobAbortedError("deadline")), Math.min(2147483647, Math.max(0, untilDeadline))) : void 0;
    let result;
    try {
      result = await this.runHandler(cap, msg, job, workerId);
    } finally {
      clearInterval(extender);
      if (deadlineTimer) clearTimeout(deadlineTimer);
    }
    const durationMs = Date.now() - startedAt;
    const abortReason = job.abort.signal.reason?.reason;
    if (abortReason === "cancelled") {
      this.metrics.jobsCancelled++;
      await this.deleteMessage(job);
      this.safeEmit("job:cancelled", { ...base, durationMs });
      return;
    }
    const outcome = await this.postResult(jobId, workerId, result);
    if (outcome.kind === "accepted") {
      if (outcome.requeued) await this.releaseMessage(job);
      else await this.deleteMessage(job);
    } else if (outcome.kind === "conflict") {
      await this.deleteMessage(job);
    } else if (outcome.kind === "unauthorized") {
      await this.releaseMessage(job);
    }
    const final = outcome.body;
    if (final.status === "succeeded" && outcome.kind === "accepted") {
      this.metrics.jobsCompleted++;
      this.safeEmit("job:done", { ...base, durationMs, summary: final.summary, output: final.output });
    } else {
      this.metrics.jobsFailed++;
      const error = final.error ?? { code: "RESULT_NOT_RECORDED", message: outcome.kind === "accepted" ? "failed" : `result not recorded (${outcome.kind})` };
      this.safeEmit("job:failed", { ...base, durationMs, error, requeued: outcome.kind === "accepted" && outcome.requeued, posted: outcome.kind === "accepted" });
    }
  }
  /** Validate the input, run the handler and turn its outcome into a result body. Never throws. */
  async runHandler(cap, msg, job, workerId) {
    if (!cap) {
      return failure("UNKNOWN_CAPABILITY", `This worker has no capability "${msg.capability}"`, true);
    }
    const idempotent = cap.descriptor.execution.idempotent === true;
    if (msg.capabilityVersion && msg.capabilityVersion !== cap.descriptor.version) {
      this.log.warn("job was created for another capability version", { jobId: msg.jobId, capability: cap.descriptor.name, jobVersion: msg.capabilityVersion, workerVersion: cap.descriptor.version });
    }
    const input = msg.input ?? {};
    const valid = cap.validateInput(input);
    if (!valid.valid) return failure("INVALID_INPUT", `The input does not match the capability's inputSchema: ${valid.reason}`, false, { reason: valid.reason });
    const ctx = {
      jobId: msg.jobId,
      attempt: msg.attempt,
      deadline: new Date(msg.deadlineAt),
      signal: job.abort.signal,
      priority: job.priority,
      capability: cap.descriptor.name,
      capabilityVersion: msg.capabilityVersion,
      requestedBy: msg.context?.requestedBy,
      traceId: msg.context?.traceId,
      logger: this.log,
      progress: (progress, message) => this.postProgress(job, workerId, progress, message)
    };
    let res;
    try {
      res = await cap.handler(input, ctx) ?? {};
    } catch (err) {
      const reason = job.abort.signal.reason?.reason;
      if (job.abort.signal.aborted && reason === "deadline") return failure("DEADLINE_EXCEEDED", "The job did not finish before its deadline", false);
      if (job.abort.signal.aborted && reason === "shutdown") return failure("WORKER_SHUTDOWN", "The worker shut down while running the job", idempotent);
      if (err instanceof JobError) {
        const e = err.toWire();
        e.message = truncateChars(e.message, 1e3);
        return { status: "failed", error: e };
      }
      this.log.warn("handler threw", { jobId: msg.jobId, capability: cap.descriptor.name, error: errorMessage(err) });
      return failure("HANDLER_ERROR", errorMessage(err) || "The handler failed", idempotent);
    }
    if (typeof res !== "object" || res === null) return failure("HANDLER_ERROR", "The handler must return an object ({ output, summary })", false);
    const body = { status: "succeeded" };
    if (res.summary !== void 0) {
      const summary = typeof res.summary === "string" ? res.summary : String(res.summary);
      body.summary = truncateChars(summary, MAX_SUMMARY_CHARS);
      if (body.summary !== summary) this.log.warn("summary truncated to 1000 characters", { jobId: msg.jobId });
    }
    if (res.output !== void 0) body.output = res.output;
    if (res.extensions !== void 0) body.extensions = res.extensions;
    if (body.output !== void 0 && cap.validateOutput) {
      const v = cap.validateOutput(body.output);
      if (!v.valid) return failure("OUTPUT_SCHEMA_MISMATCH", `The output does not match the capability's outputSchema: ${v.reason}`, false, { reason: v.reason });
    }
    return body;
  }
  async postProgress(job, workerId, progress, message) {
    if (!job.jobId || job.abort.signal.aborted) return;
    const body = { workerId };
    if (typeof progress === "number" && Number.isFinite(progress)) body.progress = Math.min(1, Math.max(0, progress));
    if (typeof message === "string") body.message = message.slice(0, 500);
    try {
      await this.api.post(`/v1/jobs/${job.jobId}/progress`, body, { retries: 2 });
    } catch (err) {
      if (err instanceof ApiError && err.status === 409 && err.code === "JOB_CANCELLED") {
        job.abort.abort(new JobAbortedError("cancelled"));
        return;
      }
      this.onApiFailure(err, "progress");
    }
  }
  /** Fit a result into the protocol limits (§7). */
  shapeResult(body) {
    if (body.status === "succeeded") {
      const bytes = (body.summary !== void 0 ? jsonBytes(body.summary) : 0) + (body.output !== void 0 ? jsonBytes(body.output) : 0);
      if (bytes > MAX_RESULT_BYTES) {
        return failure("OUTPUT_TOO_LARGE", `summary + output are ${bytes} bytes; the limit is ${MAX_RESULT_BYTES}`, false, { bytes, limit: MAX_RESULT_BYTES });
      }
      return body;
    }
    const error = body.error ?? { code: "HANDLER_ERROR", message: "failed" };
    if (jsonBytes(error) > MAX_ERROR_BYTES) {
      const trimmed = { code: error.code, message: error.message, retryable: error.retryable === true, details: { truncated: true } };
      while (jsonBytes(trimmed) > MAX_ERROR_BYTES && trimmed.message.length > 0) trimmed.message = truncateChars(trimmed.message, Math.floor([...trimmed.message].length / 2));
      return { status: "failed", error: trimmed };
    }
    return { ...body, error };
  }
  async postResult(jobId, workerId, initial) {
    let body = this.shapeResult(initial);
    for (let round = 0; round < 3; round++) {
      const wire = { protocolVersion: PROTOCOL_VERSION, workerId, ...body };
      const local = validateJobResult(wire);
      if (!local.valid && body.status === "succeeded") {
        body = failure("INVALID_RESULT", `The result is not a valid job result: ${local.reason}`, false);
        continue;
      }
      try {
        const res = await this.api.post(`/v1/jobs/${jobId}/result`, wire, { retries: 6 });
        return { kind: "accepted", requeued: res?.requeued === true, body };
      } catch (err) {
        if (!(err instanceof ApiError)) {
          this.log.warn("result post failed", { jobId, error: errorMessage(err) });
          return { kind: "lost", body };
        }
        if (err.status === 413) {
          if (body.error?.code === "OUTPUT_TOO_LARGE") return { kind: "lost", body };
          body = failure("OUTPUT_TOO_LARGE", "The gateway refused the result as too large (413)", false);
          continue;
        }
        if (err.status === 400 && body.status === "succeeded") {
          body = failure("RESULT_REJECTED", `The gateway rejected the result: ${err.message}`, false);
          continue;
        }
        if (err.status === 409) {
          this.log.info("result not recorded: job already finished", { jobId, code: err.code });
          return { kind: "conflict", body };
        }
        if (err.status === 401) {
          this.fatal(err);
          return { kind: "unauthorized", body };
        }
        this.onApiFailure(err, "result post");
        return { kind: "lost", body };
      }
    }
    return { kind: "lost", body };
  }
};
function createWorker(options) {
  return new Worker(options);
}
// Annotate the CommonJS export names for ESM import in node:
0 && (module.exports = {
  ApiError,
  DEFAULT_DRAIN_TIMEOUT_MS,
  JobAbortedError,
  JobError,
  MAX_ERROR_BYTES,
  MAX_RESULT_BYTES,
  MAX_SUMMARY_CHARS,
  PROTOCOL_MAJOR,
  PROTOCOL_VERSION,
  SDK_NAME,
  SDK_VERSION,
  Worker,
  WorkerConfigError,
  WorkerError,
  awsSqsTransport,
  createJsonLogger,
  createWorker,
  silentLogger
});
//# sourceMappingURL=index.cjs.map