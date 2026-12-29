// The worker side of Worker Protocol v1 (orchestrator docs/WORKER_PROTOCOL.md):
// registration (§4), heartbeat / credentials / deregister (§5), polling (§6),
// jobs (§7) and errors (§8).
import { EventEmitter } from "node:events";
import { hostname } from "node:os";
import type {
  AwsTemporaryCredentials,
  CapabilityDescriptor,
  CredentialsResponse,
  Extensions,
  HeartbeatResponse,
  JobMessage,
  JobPriority,
  JobStartResponse,
  JobError as WireJobError,
  RegistrationResponse,
  RejectedCapability,
  WorkerManifest,
  WorkerQueues,
  WorkerRuntimeStatus,
} from "./shared-types/index";
import { PROTOCOL_VERSION } from "./shared-types/index";
import { ApiError, JobError, WorkerConfigError, WorkerError } from "./errors";
import { ApiClient, type FetchLike } from "./http";
import { createJsonLogger, safeLogger, type Logger, type LogLevel } from "./logger";
import { Poller, type ReceivedMessage } from "./poller";
import { awsSqsTransport, isCredentialError, type SqsTransport, type SqsTransportFactory } from "./sqs";
import { compileSchema, validateCapabilityShape, validateJobResult, validateManifest, type ValidationResult } from "./validation";
import { errorMessage, jsonBytes, Notifier, sleep } from "./util";
import { SDK_NAME, SDK_VERSION } from "./version";

// ---------------------------------------------------------------------------
// Limits and timings (protocol §5, §7)
// ---------------------------------------------------------------------------

/** `summary` + `output` serialized limit of a result (§7). */
export const MAX_RESULT_BYTES = 307_200;
/** Serialized `error` limit of a result. */
export const MAX_ERROR_BYTES = 8_192;
/** `summary` length limit in characters (schema maxLength). */
export const MAX_SUMMARY_CHARS = 1000;
/** Refresh the AWS credentials when fewer than this many ms remain (§5). */
export const CREDENTIAL_REFRESH_MARGIN_MS = 5 * 60_000;
/** Extend a running job's message visibility at least this often (§7). */
export const VISIBILITY_EXTEND_INTERVAL_MS = 30_000;
/** Default graceful drain on stop / SIGTERM. */
export const DEFAULT_DRAIN_TIMEOUT_MS = 25_000;
/** After the drain timeout, how long aborted jobs get to report before deregistering anyway. */
const SHUTDOWN_GRACE_MS = 5_000;

const JOB_ID_RE = /^job_[0-9A-HJKMNP-TV-Z]{26}$/;
const WORKER_TYPE_RE = /^[a-z][a-z0-9-]{0,22}[a-z0-9]$/;
const INSTANCE_ID_RE = /^[A-Za-z0-9._-]{1,64}$/;

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

export interface WorkerOptions {
  /** Worker API base URL, e.g. `https://<api-id>.execute-api.<region>.amazonaws.com/prod`. */
  apiUrl: string;
  /** Preshared worker token (`ldm_wkr_…`). Never logged. */
  token: string;
  /** Worker type, `^[a-z][a-z0-9-]{0,22}[a-z0-9]$` (not `gateway`). */
  type: string;
  /** Stable per container, `[A-Za-z0-9._-]{1,64}`. Default: the sanitized `os.hostname()`. */
  instanceId?: string;
  /** The worker's own version. */
  version: string;
  displayName?: string;
  description?: string;
  /** Concurrent jobs (slots), 1–256. Default 1. */
  maxConcurrentJobs?: number;
  /** Advertised input limit in bytes, ≤ 65 536. */
  maxInputBytes?: number;
  /** Manifest-level extensions, namespaced (`{ "com.example.thing": { … } }`). */
  extensions?: Extensions;
  /** Logger. Default: JSON lines on stderr at `logLevel`. */
  logger?: Logger;
  /** Level of the default logger (ignored when `logger` is given). Default `info`. */
  logLevel?: LogLevel;
  /** Drain on SIGTERM / SIGINT, then exit the process. Default true. */
  handleSignals?: boolean;
  /** How long `stop()` waits for in-flight jobs before aborting them. Default 25 000 ms. */
  drainTimeoutMs?: number;
  /** Per-request timeout for Worker API calls. Default 30 000 ms. */
  requestTimeoutMs?: number;
  /** Advanced / tests: replace `fetch`. */
  fetch?: FetchLike;
  /** Advanced / tests: replace the SQS transport (default: @aws-sdk/client-sqs). */
  sqsTransport?: SqsTransportFactory;
}

/** Why a job's `ctx.signal` aborted. */
export type JobAbortReason = "cancelled" | "deadline" | "shutdown";

/** The `reason` of an aborted `ctx.signal`. */
export class JobAbortedError extends Error {
  override readonly name = "JobAbortedError";
  constructor(readonly reason: JobAbortReason) {
    super(
      reason === "cancelled" ? "The job was cancelled" : reason === "deadline" ? "The job's deadline passed" : "The worker is shutting down",
    );
  }
}

export interface JobContext {
  jobId: string;
  /** Delivery attempt as counted by the gateway (1-based). */
  attempt: number;
  /** `deadlineAt` of the job: after it the gateway expires the job. */
  deadline: Date;
  /** Aborts on cancellation, deadline or worker shutdown. `signal.reason` is a {@link JobAbortedError}. */
  signal: AbortSignal;
  priority: JobPriority;
  capability: string;
  capabilityVersion: string;
  requestedBy?: string;
  traceId?: string;
  logger: Logger;
  /** Report progress (0..1) and/or a message. Renews the lease. Never throws. */
  progress(progress?: number, message?: string): Promise<void>;
}

export interface HandlerResult<O = unknown> {
  output?: O;
  /** Speakable summary, ≤ 1000 characters (longer ones are truncated). */
  summary?: string;
  extensions?: Extensions;
}

export type CapabilityHandler<I = Record<string, unknown>, O = unknown> = (
  input: I,
  ctx: JobContext,
) => HandlerResult<O> | Promise<HandlerResult<O>>;

export interface RegisteredEvent {
  workerId: string;
  accepted: string[];
  rejected: RejectedCapability[];
  /** True for a re-registration after the gateway lost or replaced the worker. */
  reregistration: boolean;
}
export interface JobStartEvent {
  jobId: string;
  capability: string;
  attempt: number;
  priority: JobPriority;
}
export interface JobDoneEvent extends JobStartEvent {
  durationMs: number;
  summary?: string;
  output?: unknown;
}
export interface JobFailedEvent extends JobStartEvent {
  durationMs: number;
  error: WireJobError;
  /** The gateway put the job back in the queue (retryable failure with attempts left). */
  requeued: boolean;
  /** False when the result could not be recorded (e.g. the job was already finished). */
  posted: boolean;
}
export interface JobCancelledEvent extends JobStartEvent {
  durationMs: number;
}
export interface StoppedEvent {
  reason: string;
}

export interface WorkerEvents {
  registered: [RegisteredEvent];
  "job:start": [JobStartEvent];
  "job:done": [JobDoneEvent];
  "job:failed": [JobFailedEvent];
  "job:cancelled": [JobCancelledEvent];
  error: [Error];
  stopped: [StoppedEvent];
}

// ---------------------------------------------------------------------------
// Internals
// ---------------------------------------------------------------------------

interface Capability {
  descriptor: CapabilityDescriptor;
  handler: CapabilityHandler<never, unknown>;
  validateInput: (d: unknown) => ValidationResult;
  validateOutput?: (d: unknown) => ValidationResult;
}

interface Session {
  workerId: string;
  queues: WorkerQueues;
  region: string;
  credentials: AwsTemporaryCredentials;
  heartbeatIntervalSeconds: number;
  visibilityTimeoutSeconds: number;
  maxLongPollSeconds: number;
}

interface ActiveJob {
  key: number;
  priority: JobPriority;
  queueUrl: string;
  receiptHandle: string;
  transport: SqsTransport;
  abort: AbortController;
  jobId?: string;
  done: Promise<void>;
}

type ResultBody = { status: "succeeded" | "failed"; summary?: string; output?: unknown; error?: WireJobError; extensions?: Extensions };

type State = "idle" | "starting" | "running" | "stopping" | "stopped";

function defaultInstanceId(): string {
  const id = hostname().replace(/[^A-Za-z0-9._-]/g, "-").slice(0, 64);
  return id || "worker";
}

function truncateChars(s: string, max: number): string {
  const chars = [...s];
  return chars.length <= max ? s : `${chars.slice(0, max - 1).join("")}…`;
}

const failure = (code: string, message: string, retryable: boolean, details?: Record<string, unknown>): ResultBody => ({
  status: "failed",
  error: { code, message: truncateChars(message, 1000), retryable, ...(details ? { details } : {}) },
});

// ---------------------------------------------------------------------------
// Worker
// ---------------------------------------------------------------------------

export class Worker extends EventEmitter<WorkerEvents> {
  readonly type: string;
  readonly instanceId: string;
  readonly maxConcurrentJobs: number;

  private readonly opts: WorkerOptions;
  private readonly log: Logger;
  private readonly api: ApiClient;
  private readonly transportFactory: SqsTransportFactory;
  private readonly caps = new Map<string, Capability>();
  private readonly active = new Map<number, ActiveJob>();
  private readonly notifier = new Notifier();
  private readonly lifecycle = new AbortController();
  private readonly heartbeatStop = new AbortController();
  private nextKey = 1;
  private state: State = "idle";
  private manifest?: WorkerManifest;
  private session?: Session;
  private transport?: SqsTransport;
  private poller?: Poller;
  private heartbeatLoopDone?: Promise<void>;
  private reregistering?: Promise<void>;
  private refreshing?: Promise<void>;
  private startPromise?: Promise<void>;
  private stopPromise?: Promise<void>;
  private fatalError?: Error;
  private signalHandler?: (sig: NodeJS.Signals) => void;
  private signalCount = 0;
  private metrics = { jobsCompleted: 0, jobsFailed: 0, jobsCancelled: 0 };

  constructor(opts: WorkerOptions) {
    super();
    if (!opts || typeof opts !== "object") throw new WorkerConfigError("createWorker(options) requires an options object");
    if (typeof opts.apiUrl !== "string" || !/^https?:\/\/[^\s]+$/.test(opts.apiUrl)) {
      throw new WorkerConfigError("apiUrl must be the Worker API base URL (https://…)");
    }
    if (typeof opts.token !== "string" || opts.token.trim() === "") throw new WorkerConfigError("token is required (a worker token, ldm_wkr_…)");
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
    if (opts.drainTimeoutMs !== undefined && !(opts.drainTimeoutMs >= 0)) throw new WorkerConfigError("drainTimeoutMs must be ≥ 0");

    this.opts = opts;
    this.type = opts.type;
    this.instanceId = instanceId;
    this.maxConcurrentJobs = max;
    this.log = safeLogger(opts.logger ?? createJsonLogger(opts.logLevel ?? "info"));
    this.api = new ApiClient({ apiUrl: opts.apiUrl, token: opts.token, fetch: opts.fetch, logger: this.log, requestTimeoutMs: opts.requestTimeoutMs });
    this.transportFactory = opts.sqsTransport ?? awsSqsTransport;
  }

  /** The gateway-assigned worker ID, once registered. */
  get workerId(): string | undefined {
    return this.session?.workerId;
  }

  /** Number of jobs currently running. */
  get activeJobs(): number {
    return this.active.size;
  }

  /**
   * Declare a capability and its handler. Call before `start()`. The
   * descriptor is checked against the manifest schema at once, and its input
   * and output schemas are compiled; problems throw a {@link WorkerConfigError}.
   */
  capability<I = Record<string, unknown>, O = unknown>(descriptor: CapabilityDescriptor, handler: CapabilityHandler<I, O>): this {
    if (this.state !== "idle") throw new WorkerConfigError("capability() must be called before start()");
    if (typeof handler !== "function") throw new WorkerConfigError("capability(descriptor, handler): handler must be a function");
    const name = (descriptor as { name?: unknown })?.name;
    const label = typeof name === "string" ? name : "(unnamed)";
    const shape = validateCapabilityShape(descriptor);
    if (!shape.valid) throw new WorkerConfigError(`capability "${label}" is invalid: ${shape.reason}`);
    if (this.caps.has(descriptor.name)) throw new WorkerConfigError(`capability "${label}" is declared twice`);
    const compile = (field: "inputSchema" | "outputSchema") => {
      const schema = descriptor[field];
      if (schema === undefined) return undefined;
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
      descriptor: JSON.parse(JSON.stringify(descriptor)) as CapabilityDescriptor,
      handler: handler as CapabilityHandler<never, unknown>,
      validateInput,
      validateOutput: compile("outputSchema"),
    });
    return this;
  }

  /** The registration manifest built from the options and declared capabilities. */
  buildManifest(): WorkerManifest {
    if (this.caps.size === 0) throw new WorkerConfigError("declare at least one capability before start()");
    const o = this.opts;
    const worker: WorkerManifest["worker"] = { type: o.type, instanceId: this.instanceId, version: o.version };
    if (o.displayName !== undefined) worker.displayName = o.displayName;
    if (o.description !== undefined) worker.description = o.description;
    const manifest: WorkerManifest = {
      protocolVersion: PROTOCOL_VERSION,
      worker,
      sdk: { name: SDK_NAME, version: SDK_VERSION },
      capabilities: [...this.caps.values()].map((c) => c.descriptor),
      limits: { maxConcurrentJobs: this.maxConcurrentJobs, ...(o.maxInputBytes !== undefined ? { maxInputBytes: o.maxInputBytes } : {}) },
    };
    if (o.extensions !== undefined) manifest.extensions = o.extensions;
    const v = validateManifest(manifest);
    if (!v.valid) throw new WorkerConfigError(`the worker manifest is invalid: ${v.reason}`);
    return manifest;
  }

  /** Register and start polling. Resolves once registered and polling; rejects if registration fails. */
  start(): Promise<void> {
    if (this.state !== "idle") return Promise.reject(new WorkerConfigError("start() may be called only once"));
    this.state = "starting";
    this.startPromise = this.doStart();
    return this.startPromise;
  }

  /** Drain: stop polling, let in-flight jobs finish (abort them after `drainTimeoutMs`), deregister. Never rejects. */
  stop(reason = "shutdown"): Promise<void> {
    this.stopPromise ??= this.doStop(reason).catch((err) => {
      this.log.error("stop failed", { error: errorMessage(err) });
    });
    return this.stopPromise;
  }

  // --- lifecycle ------------------------------------------------------------

  private async doStart(): Promise<void> {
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
      session: () =>
        this.session && this.transport && !this.reregistering
          ? { transport: this.transport, queues: this.session.queues, waitTimeSeconds: this.session.maxLongPollSeconds }
          : undefined,
      canAdmit: () => this.state === "running" && !this.reregistering && !this.fatalError,
      admit: (r) => this.admit(r),
      onReceiveError: (_p, err) => {
        if (isCredentialError(err)) void this.refreshCredentials(true);
      },
      notifier: this.notifier,
      logger: this.log,
    });
    this.heartbeatLoopDone = this.heartbeatLoop();
    this.poller.start();
    this.installSignalHandlers();
    this.log.info("worker started", { type: this.type, instanceId: this.instanceId, workerId: this.session?.workerId, maxConcurrentJobs: this.maxConcurrentJobs });
  }

  private async doStop(reason: string): Promise<void> {
    if (this.startPromise) await this.startPromise.catch(() => undefined);
    if (this.state === "idle" || this.state === "stopped") {
      this.state = "stopped";
      this.removeSignalHandlers();
      return;
    }
    this.state = "stopping";
    this.log.info("worker stopping", { reason, activeJobs: this.active.size });
    this.lifecycle.abort(); // ends any re-registration attempt
    this.notifier.notify();
    await this.poller?.stop();

    const drainMs = this.fatalError ? 0 : (this.opts.drainTimeoutMs ?? DEFAULT_DRAIN_TIMEOUT_MS);
    if (!(await this.waitIdle(drainMs))) {
      this.log.warn("drain timeout: aborting in-flight jobs", { activeJobs: this.active.size });
      for (const job of this.active.values()) job.abort.abort(new JobAbortedError("shutdown"));
      if (!(await this.waitIdle(SHUTDOWN_GRACE_MS))) this.log.warn("jobs still running after abort; deregistering anyway", { activeJobs: this.active.size });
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
      /* ignore */
    }
    this.state = "stopped";
    this.log.info("worker stopped", { reason });
    this.safeEmit("stopped", { reason });
  }

  /** Wait until no job is active, at most `ms`. True when idle. */
  private async waitIdle(ms: number): Promise<boolean> {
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

  private installSignalHandlers(): void {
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

  private removeSignalHandlers(): void {
    if (!this.signalHandler) return;
    process.off("SIGTERM", this.signalHandler);
    process.off("SIGINT", this.signalHandler);
    this.signalHandler = undefined;
  }

  /** The token was revoked (401) or the worker cannot run any more: stop and report. */
  private fatal(err: Error): void {
    if (this.fatalError) return;
    this.fatalError = err;
    this.emitError(new WorkerError(err instanceof ApiError && err.status === 401 ? "UNAUTHORIZED" : "FATAL", `worker stopped: ${err.message}`, { fatal: true, cause: err }));
    void this.stop("fatal");
  }

  private emitError(err: WorkerError): void {
    this.log.error(err.message, { code: err.code, fatal: err.fatal });
    if (this.listenerCount("error") > 0) this.safeEmit("error", err);
  }

  private safeEmit<K extends keyof WorkerEvents>(event: K, ...args: WorkerEvents[K]): void {
    try {
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      (this.emit as any)(event, ...args);
    } catch (err) {
      this.log.error("event listener threw", { event, error: errorMessage(err) });
    }
  }

  // --- registration -----------------------------------------------------------

  private async register(reregistration: boolean, retries: number): Promise<void> {
    const manifest = this.manifest as WorkerManifest;
    const reg = await this.api.post<RegistrationResponse>("/v1/workers/register", manifest, { retries, signal: this.lifecycle.signal });
    this.session = {
      workerId: reg.workerId,
      queues: reg.queues,
      region: reg.region,
      credentials: reg.credentials,
      heartbeatIntervalSeconds: reg.heartbeatIntervalSeconds > 0 ? reg.heartbeatIntervalSeconds : 30,
      visibilityTimeoutSeconds: reg.visibilityTimeoutSeconds > 0 ? reg.visibilityTimeoutSeconds : 60,
      maxLongPollSeconds: Number.isFinite(reg.maxLongPollSeconds) && reg.maxLongPollSeconds >= 0 ? Math.min(20, reg.maxLongPollSeconds) : 20,
    };
    this.transport ??= this.transportFactory({ region: reg.region, credentials: () => (this.session as Session).credentials });
    const rejected = Array.isArray(reg.rejected) ? reg.rejected : [];
    const accepted = Array.isArray(reg.accepted) ? reg.accepted : [];
    this.log.info(reregistration ? "re-registered" : "registered", { workerId: reg.workerId, accepted, rejected: rejected.map((r) => r.name) });
    if (rejected.length) {
      this.emitError(
        new WorkerError("CAPABILITY_REJECTED", `the gateway rejected ${rejected.length} capability(ies): ${rejected.map((r) => `${r.name} (${r.reason})`).join("; ")}`, {
          data: { rejected },
        }),
      );
    }
    this.safeEmit("registered", { workerId: reg.workerId, accepted, rejected, reregistration });
    this.notifier.notify();
  }

  /** Register again (heartbeat `reregister` action or 404 WORKER_NOT_FOUND). Single-flight. */
  private reregister(why: string): Promise<void> {
    if (this.state !== "running" || this.fatalError) return Promise.resolve();
    if (this.reregistering) return this.reregistering;
    this.log.warn("re-registering", { reason: why });
    this.reregistering = this.register(true, Infinity)
      .catch((err) => {
        if (this.lifecycle.signal.aborted) return;
        // Only non-transient errors get here (transient ones are retried forever).
        this.fatal(err instanceof Error ? err : new Error(String(err)));
      })
      .finally(() => {
        this.reregistering = undefined;
        this.notifier.notify();
      });
    this.notifier.notify();
    return this.reregistering;
  }

  /** Classify a failed Worker API call made with the current session. */
  private onApiFailure(err: unknown, what: string): void {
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

  private async heartbeatLoop(): Promise<void> {
    const signal = this.heartbeatStop.signal;
    while (!signal.aborted) {
      await sleep((this.session?.heartbeatIntervalSeconds ?? 30) * 1000, signal);
      if (signal.aborted) break;
      try {
        await this.heartbeatOnce();
      } catch (err) {
        this.log.error("heartbeat tick failed", { error: errorMessage(err) });
      }
    }
  }

  private runtimeStatus(): WorkerRuntimeStatus {
    if (this.state === "stopping") return "draining";
    return this.active.size >= this.maxConcurrentJobs ? "busy" : "ready";
  }

  private activeJobIds(): string[] {
    const ids = new Set<string>();
    for (const j of this.active.values()) if (j.jobId) ids.add(j.jobId);
    return [...ids];
  }

  private async heartbeatOnce(): Promise<void> {
    const s = this.session;
    if (!s || this.reregistering || this.fatalError) return;
    try {
      const hb = await this.api.post<HeartbeatResponse>(
        `/v1/workers/${s.workerId}/heartbeat`,
        { protocolVersion: PROTOCOL_VERSION, status: this.runtimeStatus(), activeJobIds: this.activeJobIds(), metrics: { ...this.metrics, activeJobs: this.active.size } },
        { retries: 2, signal: this.heartbeatStop.signal },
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
  private refreshCredentials(force: boolean): Promise<void> {
    if (this.refreshing) return this.refreshing;
    const s = this.session;
    if (!s || this.reregistering || this.fatalError) return Promise.resolve();
    const remaining = Date.parse(s.credentials.expiresAt) - Date.now();
    if (!force && Number.isFinite(remaining) && remaining >= CREDENTIAL_REFRESH_MARGIN_MS) return Promise.resolve();
    this.refreshing = (async () => {
      try {
        const res = await this.api.post<CredentialsResponse>(`/v1/workers/${s.workerId}/credentials`, undefined, { retries: 2, signal: this.heartbeatStop.signal });
        if (res?.credentials && this.session === s) {
          s.credentials = res.credentials;
          this.log.info("credentials refreshed", { expiresAt: res.credentials.expiresAt });
        }
      } catch (err) {
        if (!this.heartbeatStop.signal.aborted) this.onApiFailure(err, "credential refresh");
      }
    })().finally(() => {
      this.refreshing = undefined;
    });
    return this.refreshing;
  }

  private cancelJob(jobId: string): void {
    for (const j of this.active.values()) {
      if (j.jobId === jobId && !j.abort.signal.aborted) {
        this.log.info("job cancelled by the gateway", { jobId });
        j.abort.abort(new JobAbortedError("cancelled"));
      }
    }
  }

  // --- jobs -----------------------------------------------------------------------

  private admit(r: ReceivedMessage): void {
    const key = this.nextKey++;
    const job: ActiveJob = {
      key,
      priority: r.priority,
      queueUrl: r.queueUrl,
      receiptHandle: r.message.receiptHandle,
      transport: r.transport,
      abort: new AbortController(),
      done: Promise.resolve(),
    };
    this.active.set(key, job);
    job.done = this.runJob(job, r.message.body)
      .catch((err) => this.log.error("job runner failed", { jobId: job.jobId, error: errorMessage(err) }))
      .finally(() => {
        this.active.delete(key);
        this.notifier.notify();
      });
  }

  private async deleteMessage(job: ActiveJob): Promise<void> {
    try {
      await job.transport.delete(job.queueUrl, job.receiptHandle);
    } catch (err) {
      this.log.warn("sqs delete failed", { jobId: job.jobId, error: (err as { name?: string })?.name ?? errorMessage(err) });
    }
  }

  private async releaseMessage(job: ActiveJob): Promise<void> {
    try {
      await job.transport.changeVisibility(job.queueUrl, job.receiptHandle, 0);
    } catch (err) {
      this.log.warn("sqs release failed", { jobId: job.jobId, error: (err as { name?: string })?.name ?? errorMessage(err) });
    }
  }

  private async runJob(job: ActiveJob, body: string): Promise<void> {
    const session = this.session as Session;
    const workerId = session.workerId;

    let parsed: Partial<JobMessage> | undefined;
    try {
      parsed = JSON.parse(body) as Partial<JobMessage>;
    } catch {
      parsed = undefined;
    }
    if (!parsed || typeof parsed.jobId !== "string" || !JOB_ID_RE.test(parsed.jobId)) {
      this.log.warn("dropping a message that is not a job message", { queue: job.priority });
      await this.deleteMessage(job);
      return;
    }
    const jobId = parsed.jobId;
    job.jobId = jobId;

    // §7 start. 409 / JOB_NOT_FOUND: delete and skip. WORKER_NOT_FOUND: keep it, re-register.
    let started: JobStartResponse;
    try {
      started = await this.api.post<JobStartResponse>(`/v1/jobs/${jobId}/start`, { workerId, attempt: Number.isInteger(parsed.attempt) ? parsed.attempt : 1 }, { retries: 4 });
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
    const msg = started?.job && typeof started.job === "object" ? started.job : (parsed as JobMessage);
    await this.execute(job, msg, workerId, session);
  }

  private async execute(job: ActiveJob, msg: JobMessage, workerId: string, session: Session): Promise<void> {
    const jobId = msg.jobId;
    const cap = this.caps.get(msg.capability);
    const base: JobStartEvent = { jobId, capability: msg.capability, attempt: msg.attempt, priority: job.priority };
    const startedAt = Date.now();
    this.safeEmit("job:start", base);

    // Keep the message invisible while working (§7 long-running jobs).
    const visibility = session.visibilityTimeoutSeconds;
    const extendEvery = Math.max(50, Math.min(VISIBILITY_EXTEND_INTERVAL_MS, (visibility * 1000) / 2));
    const extender = setInterval(() => {
      job.transport.changeVisibility(job.queueUrl, job.receiptHandle, visibility).catch((err: unknown) => {
        this.log.warn("visibility extension failed", { jobId, error: (err as { name?: string })?.name ?? errorMessage(err) });
      });
    }, extendEvery);

    const deadline = new Date(msg.deadlineAt);
    const untilDeadline = deadline.getTime() - Date.now();
    const deadlineTimer = Number.isFinite(untilDeadline)
      ? setTimeout(() => job.abort.abort(new JobAbortedError("deadline")), Math.min(2_147_483_647, Math.max(0, untilDeadline)))
      : undefined;

    let result: ResultBody;
    try {
      result = await this.runHandler(cap, msg, job, workerId);
    } finally {
      clearInterval(extender);
      if (deadlineTimer) clearTimeout(deadlineTimer);
    }

    const durationMs = Date.now() - startedAt;
    const abortReason = (job.abort.signal.reason as JobAbortedError | undefined)?.reason;
    if (abortReason === "cancelled") {
      // §5: MUST NOT post a result for a cancelled job. It is terminal: drop the message.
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
      await this.deleteMessage(job); // already recorded, cancelled or expired
    } else if (outcome.kind === "unauthorized") {
      await this.releaseMessage(job);
    }
    // "lost": leave the message; SQS redelivers it once the lease and visibility lapse.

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
  private async runHandler(cap: Capability | undefined, msg: JobMessage, job: ActiveJob, workerId: string): Promise<ResultBody> {
    if (!cap) {
      // Another instance of this type may still serve it (mixed versions): retryable.
      return failure("UNKNOWN_CAPABILITY", `This worker has no capability "${msg.capability}"`, true);
    }
    const idempotent = cap.descriptor.execution.idempotent === true;
    if (msg.capabilityVersion && msg.capabilityVersion !== cap.descriptor.version) {
      this.log.warn("job was created for another capability version", { jobId: msg.jobId, capability: cap.descriptor.name, jobVersion: msg.capabilityVersion, workerVersion: cap.descriptor.version });
    }
    const input = msg.input ?? {};
    const valid = cap.validateInput(input);
    if (!valid.valid) return failure("INVALID_INPUT", `The input does not match the capability's inputSchema: ${valid.reason}`, false, { reason: valid.reason });

    const ctx: JobContext = {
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
      progress: (progress, message) => this.postProgress(job, workerId, progress, message),
    };

    let res: HandlerResult;
    try {
      res = (await (cap.handler as CapabilityHandler<unknown, unknown>)(input, ctx)) ?? {};
    } catch (err) {
      const reason = (job.abort.signal.reason as JobAbortedError | undefined)?.reason;
      if (job.abort.signal.aborted && reason === "deadline") return failure("DEADLINE_EXCEEDED", "The job did not finish before its deadline", false);
      if (job.abort.signal.aborted && reason === "shutdown") return failure("WORKER_SHUTDOWN", "The worker shut down while running the job", idempotent);
      if (err instanceof JobError) {
        const e = err.toWire();
        e.message = truncateChars(e.message, 1000);
        return { status: "failed", error: e };
      }
      this.log.warn("handler threw", { jobId: msg.jobId, capability: cap.descriptor.name, error: errorMessage(err) });
      return failure("HANDLER_ERROR", errorMessage(err) || "The handler failed", idempotent);
    }

    if (typeof res !== "object" || res === null) return failure("HANDLER_ERROR", "The handler must return an object ({ output, summary })", false);
    const body: ResultBody = { status: "succeeded" };
    if (res.summary !== undefined) {
      const summary = typeof res.summary === "string" ? res.summary : String(res.summary);
      body.summary = truncateChars(summary, MAX_SUMMARY_CHARS);
      if (body.summary !== summary) this.log.warn("summary truncated to 1000 characters", { jobId: msg.jobId });
    }
    if (res.output !== undefined) body.output = res.output;
    if (res.extensions !== undefined) body.extensions = res.extensions;

    if (body.output !== undefined && cap.validateOutput) {
      const v = cap.validateOutput(body.output);
      if (!v.valid) return failure("OUTPUT_SCHEMA_MISMATCH", `The output does not match the capability's outputSchema: ${v.reason}`, false, { reason: v.reason });
    }
    return body;
  }

  private async postProgress(job: ActiveJob, workerId: string, progress?: number, message?: string): Promise<void> {
    if (!job.jobId || job.abort.signal.aborted) return;
    const body: Record<string, unknown> = { workerId };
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
  private shapeResult(body: ResultBody): ResultBody {
    if (body.status === "succeeded") {
      const bytes = (body.summary !== undefined ? jsonBytes(body.summary) : 0) + (body.output !== undefined ? jsonBytes(body.output) : 0);
      if (bytes > MAX_RESULT_BYTES) {
        return failure("OUTPUT_TOO_LARGE", `summary + output are ${bytes} bytes; the limit is ${MAX_RESULT_BYTES}`, false, { bytes, limit: MAX_RESULT_BYTES });
      }
      return body;
    }
    const error = body.error ?? { code: "HANDLER_ERROR", message: "failed" };
    if (jsonBytes(error) > MAX_ERROR_BYTES) {
      const trimmed: WireJobError = { code: error.code, message: error.message, retryable: error.retryable === true, details: { truncated: true } };
      while (jsonBytes(trimmed) > MAX_ERROR_BYTES && trimmed.message.length > 0) trimmed.message = truncateChars(trimmed.message, Math.floor([...trimmed.message].length / 2));
      return { status: "failed", error: trimmed };
    }
    return { ...body, error };
  }

  private async postResult(
    jobId: string,
    workerId: string,
    initial: ResultBody,
  ): Promise<{ kind: "accepted"; requeued: boolean; body: ResultBody } | { kind: "conflict" | "lost" | "unauthorized"; body: ResultBody }> {
    let body = this.shapeResult(initial);
    for (let round = 0; round < 3; round++) {
      const wire = { protocolVersion: PROTOCOL_VERSION, workerId, ...body };
      const local = validateJobResult(wire);
      if (!local.valid && body.status === "succeeded") {
        body = failure("INVALID_RESULT", `The result is not a valid job result: ${local.reason}`, false);
        continue;
      }
      try {
        const res = await this.api.post<{ requeued?: boolean } | undefined>(`/v1/jobs/${jobId}/result`, wire, { retries: 6 });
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
}

/** Create a worker. See the README for the full API. */
export function createWorker(options: WorkerOptions): Worker {
  return new Worker(options);
}
