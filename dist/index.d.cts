import { EventEmitter } from 'node:events';

declare const PROTOCOL_VERSION: "1.0";
declare const PROTOCOL_MAJOR: 1;
/** Known values; unknown values from newer peers fall back per §1 of the spec. */
type ExecutionMode = "sync" | "async" | "auto";
type JobPriority = "high" | "normal";
type CapabilityEffects = "none" | "read" | "write" | "destructive";
/** Namespaced, opaque-to-the-gateway extension data. */
type Extensions = Record<string, Record<string, unknown>>;
/** A JSON Schema document (draft 2020-12). Kept loose on purpose. */
type JsonSchema = Record<string, unknown>;
interface CapabilityExecution {
    mode: ExecutionMode;
    expectedDurationMs: number;
    timeoutMs: number;
    priority: JobPriority;
    idempotent?: boolean;
    maxAttempts?: number;
}
interface CapabilityDescriptor {
    name: string;
    version: string;
    title?: string;
    description: string;
    inputSchema: JsonSchema;
    outputSchema?: JsonSchema;
    execution: CapabilityExecution;
    effects: CapabilityEffects;
    extensions?: Extensions;
}
interface WorkerIdentity {
    type: string;
    instanceId: string;
    version: string;
    displayName?: string;
    description?: string;
}
interface WorkerLimits {
    maxConcurrentJobs?: number;
    maxInputBytes?: number;
}
interface WorkerManifest {
    protocolVersion: string;
    worker: WorkerIdentity;
    sdk?: {
        name: string;
        version: string;
    };
    capabilities: CapabilityDescriptor[];
    limits?: WorkerLimits;
    extensions?: Extensions;
}
interface AwsTemporaryCredentials {
    accessKeyId: string;
    secretAccessKey: string;
    sessionToken: string;
    expiresAt: string;
}
interface RejectedCapability {
    name: string;
    reason: string;
}
interface WorkerQueues {
    high: string;
    normal: string;
}
interface RegistrationResponse {
    protocolVersion: string;
    workerId: string;
    workerType: string;
    accepted: string[];
    rejected: RejectedCapability[];
    queues: WorkerQueues;
    region: string;
    credentials: AwsTemporaryCredentials;
    heartbeatIntervalSeconds: number;
    visibilityTimeoutSeconds: number;
    maxLongPollSeconds: number;
}
interface JobContext$1 {
    requestedBy?: string;
    traceId?: string;
}
/** SQS message body. */
interface JobMessage {
    protocolVersion: string;
    jobId: string;
    workerType: string;
    capability: string;
    capabilityVersion: string;
    priority: JobPriority;
    input: Record<string, unknown>;
    createdAt: string;
    deadlineAt: string;
    attempt: number;
    context?: JobContext$1;
    extensions?: Extensions;
}
interface JobError$1 {
    code: string;
    message: string;
    retryable?: boolean;
    details?: Record<string, unknown>;
}
interface JobResultRequest {
    protocolVersion: string;
    workerId: string;
    status: "succeeded" | "failed";
    summary?: string;
    output?: unknown;
    error?: JobError$1;
    extensions?: Extensions;
}

type LogFields = Record<string, unknown>;
interface Logger {
    debug(msg: string, fields?: LogFields): void;
    info(msg: string, fields?: LogFields): void;
    warn(msg: string, fields?: LogFields): void;
    error(msg: string, fields?: LogFields): void;
}
type LogLevel = "debug" | "info" | "warn" | "error" | "silent";
/** One JSON object per line on stderr: `{"t":…,"level":…,"msg":…,…fields}`. */
declare function createJsonLogger(level?: LogLevel, write?: (line: string) => void): Logger;
declare const silentLogger: Logger;

type FetchLike = (input: string, init: RequestInit) => Promise<Response>;

interface SqsMessage {
    body: string;
    receiptHandle: string;
    messageId?: string;
}
interface SqsTransport {
    /** Long-poll `queueUrl`. Must reject (or resolve) promptly when `signal` aborts. */
    receive(queueUrl: string, maxMessages: number, waitTimeSeconds: number, signal: AbortSignal): Promise<SqsMessage[]>;
    delete(queueUrl: string, receiptHandle: string): Promise<void>;
    changeVisibility(queueUrl: string, receiptHandle: string, visibilityTimeoutSeconds: number): Promise<void>;
    destroy?(): void;
}
interface SqsTransportConfig {
    region: string;
    /** Always returns the current credentials (they are refreshed in place). */
    credentials: () => AwsTemporaryCredentials;
}
type SqsTransportFactory = (config: SqsTransportConfig) => SqsTransport;
declare const awsSqsTransport: SqsTransportFactory;

/** `summary` + `output` serialized limit of a result (§7). */
declare const MAX_RESULT_BYTES = 307200;
/** Serialized `error` limit of a result. */
declare const MAX_ERROR_BYTES = 8192;
/** `summary` length limit in characters (schema maxLength). */
declare const MAX_SUMMARY_CHARS = 1000;
/** Default graceful drain on stop / SIGTERM. */
declare const DEFAULT_DRAIN_TIMEOUT_MS = 25000;
interface WorkerOptions {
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
type JobAbortReason = "cancelled" | "deadline" | "shutdown";
/** The `reason` of an aborted `ctx.signal`. */
declare class JobAbortedError extends Error {
    readonly reason: JobAbortReason;
    readonly name = "JobAbortedError";
    constructor(reason: JobAbortReason);
}
interface JobContext {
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
interface HandlerResult<O = unknown> {
    output?: O;
    /** Speakable summary, ≤ 1000 characters (longer ones are truncated). */
    summary?: string;
    extensions?: Extensions;
}
type CapabilityHandler<I = Record<string, unknown>, O = unknown> = (input: I, ctx: JobContext) => HandlerResult<O> | Promise<HandlerResult<O>>;
interface RegisteredEvent {
    workerId: string;
    accepted: string[];
    rejected: RejectedCapability[];
    /** True for a re-registration after the gateway lost or replaced the worker. */
    reregistration: boolean;
}
interface JobStartEvent {
    jobId: string;
    capability: string;
    attempt: number;
    priority: JobPriority;
}
interface JobDoneEvent extends JobStartEvent {
    durationMs: number;
    summary?: string;
    output?: unknown;
}
interface JobFailedEvent extends JobStartEvent {
    durationMs: number;
    error: JobError$1;
    /** The gateway put the job back in the queue (retryable failure with attempts left). */
    requeued: boolean;
    /** False when the result could not be recorded (e.g. the job was already finished). */
    posted: boolean;
}
interface JobCancelledEvent extends JobStartEvent {
    durationMs: number;
}
interface StoppedEvent {
    reason: string;
}
interface WorkerEvents {
    registered: [RegisteredEvent];
    "job:start": [JobStartEvent];
    "job:done": [JobDoneEvent];
    "job:failed": [JobFailedEvent];
    "job:cancelled": [JobCancelledEvent];
    error: [Error];
    stopped: [StoppedEvent];
}
declare class Worker extends EventEmitter<WorkerEvents> {
    readonly type: string;
    readonly instanceId: string;
    readonly maxConcurrentJobs: number;
    private readonly opts;
    private readonly log;
    private readonly api;
    private readonly transportFactory;
    private readonly caps;
    private readonly active;
    private readonly notifier;
    private readonly lifecycle;
    private readonly heartbeatStop;
    private nextKey;
    private state;
    private manifest?;
    private session?;
    private transport?;
    private poller?;
    private heartbeatLoopDone?;
    private reregistering?;
    private refreshing?;
    private startPromise?;
    private stopPromise?;
    private fatalError?;
    private signalHandler?;
    private signalCount;
    private metrics;
    constructor(opts: WorkerOptions);
    /** The gateway-assigned worker ID, once registered. */
    get workerId(): string | undefined;
    /** Number of jobs currently running. */
    get activeJobs(): number;
    /**
     * Declare a capability and its handler. Call before `start()`. The
     * descriptor is checked against the manifest schema at once, and its input
     * and output schemas are compiled; problems throw a {@link WorkerConfigError}.
     */
    capability<I = Record<string, unknown>, O = unknown>(descriptor: CapabilityDescriptor, handler: CapabilityHandler<I, O>): this;
    /** The registration manifest built from the options and declared capabilities. */
    buildManifest(): WorkerManifest;
    /** Register and start polling. Resolves once registered and polling; rejects if registration fails. */
    start(): Promise<void>;
    /** Drain: stop polling, let in-flight jobs finish (abort them after `drainTimeoutMs`), deregister. Never rejects. */
    stop(reason?: string): Promise<void>;
    private doStart;
    private doStop;
    /** Wait until no job is active, at most `ms`. True when idle. */
    private waitIdle;
    private installSignalHandlers;
    private removeSignalHandlers;
    /** The token was revoked (401) or the worker cannot run any more: stop and report. */
    private fatal;
    private emitError;
    private safeEmit;
    private register;
    /** Register again (heartbeat `reregister` action or 404 WORKER_NOT_FOUND). Single-flight. */
    private reregister;
    /** Classify a failed Worker API call made with the current session. */
    private onApiFailure;
    private heartbeatLoop;
    private runtimeStatus;
    private activeJobIds;
    private heartbeatOnce;
    /** Refresh the AWS credentials when fewer than 5 minutes remain (or now, if `force`). Single-flight; never throws. */
    private refreshCredentials;
    private cancelJob;
    private admit;
    private deleteMessage;
    private releaseMessage;
    private runJob;
    private execute;
    /** Validate the input, run the handler and turn its outcome into a result body. Never throws. */
    private runHandler;
    private postProgress;
    /** Fit a result into the protocol limits (§7). */
    private shapeResult;
    private postResult;
}
/** Create a worker. See the README for the full API. */
declare function createWorker(options: WorkerOptions): Worker;

interface JobErrorOptions {
    /** Whether the gateway may retry the job (default false). */
    retryable?: boolean;
    /** Extra structured information. Truncated if the error would exceed 8 KB. */
    details?: Record<string, unknown>;
    cause?: unknown;
}
/**
 * Throw from a capability handler to fail the job with a specific error code.
 *
 * ```ts
 * throw new JobError("NOT_FOUND", "No memory matches that question", { retryable: false });
 * ```
 */
declare class JobError extends Error {
    readonly name = "JobError";
    readonly code: string;
    readonly retryable: boolean;
    readonly details: Record<string, unknown> | undefined;
    constructor(code: string, message: string, options?: JobErrorOptions);
    /** The wire form posted in a failed result. */
    toWire(): JobError$1;
}
/** A non-2xx answer (or a network failure) from the Worker API. */
declare class ApiError extends Error {
    readonly name = "ApiError";
    /** HTTP status, or 0 for a network error / timeout. */
    readonly status: number;
    /** Gateway error code (`WORKER_NOT_FOUND`, `JOB_NOT_STARTABLE`, …), `NETWORK_ERROR` or `HTTP_ERROR`. */
    readonly code: string;
    /** The request path (never includes the token). */
    readonly path: string;
    /** Seconds from a `Retry-After` header, when present. */
    readonly retryAfterSeconds: number | undefined;
    constructor(status: number, code: string, message: string, path: string, retryAfterSeconds?: number, cause?: unknown);
    /** Protocol §8: retry 5xx, 429 and network errors; never other 4xx. */
    get transient(): boolean;
}
/** A problem with the worker's own configuration (bad option, invalid capability or manifest). */
declare class WorkerConfigError extends Error {
    readonly name = "WorkerConfigError";
}
/** Emitted on the worker's `error` event for runtime problems the SDK handled. */
declare class WorkerError extends Error {
    readonly name = "WorkerError";
    readonly code: string;
    readonly fatal: boolean;
    readonly data: Record<string, unknown> | undefined;
    constructor(code: string, message: string, opts?: {
        fatal?: boolean;
        cause?: unknown;
        data?: Record<string, unknown>;
    });
}

/** Package name, sent as `sdk.name` in the manifest. */
declare const SDK_NAME = "@local-docker-to-mcp/worker-sdk";
/** Package version, sent as `sdk.version`. A test keeps it equal to package.json. */
declare const SDK_VERSION = "1.0.1";

export { ApiError, type CapabilityDescriptor, type CapabilityEffects, type CapabilityExecution, type CapabilityHandler, DEFAULT_DRAIN_TIMEOUT_MS, type ExecutionMode, type Extensions, type FetchLike, type HandlerResult, type JobAbortReason, JobAbortedError, type JobCancelledEvent, type JobContext, type JobDoneEvent, JobError, type JobErrorOptions, type JobFailedEvent, type JobMessage, type JobContext$1 as JobMessageContext, type JobPriority, type JobResultRequest, type JobStartEvent, type JsonSchema, type LogFields, type LogLevel, type Logger, MAX_ERROR_BYTES, MAX_RESULT_BYTES, MAX_SUMMARY_CHARS, PROTOCOL_MAJOR, PROTOCOL_VERSION, type RegisteredEvent, type RegistrationResponse, type RejectedCapability, SDK_NAME, SDK_VERSION, type SqsMessage, type SqsTransport, type SqsTransportConfig, type SqsTransportFactory, type StoppedEvent, type JobError$1 as WireJobError, Worker, WorkerConfigError, WorkerError, type WorkerEvents, type WorkerIdentity, type WorkerLimits, type WorkerManifest, type WorkerOptions, awsSqsTransport, createJsonLogger, createWorker, silentLogger };
