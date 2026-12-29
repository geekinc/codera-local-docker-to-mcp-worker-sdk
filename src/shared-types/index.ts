// local-docker-to-mcp shared types — the single source of truth across repos.
// This file is managed by the orchestrator and copied to each consumer repo.
// Do NOT edit the copies in consumer repos — edit this file and run sync-types.sh.
//
// Types version: 0.3.0
// Worker Protocol: 1.0 — see orchestrator docs/WORKER_PROTOCOL.md and schemas/v1/.
// The JSON Schemas are canonical for wire validation; these types mirror them.

// ---------------------------------------------------------------------------
// Generic
// ---------------------------------------------------------------------------

export interface Entity {
  id: string;
  createdAt: string; // ISO 8601
  updatedAt: string;
}

export interface User extends Entity {
  email: string;
  displayName: string;
  roles: string[];
}

/** @deprecated template placeholder — use Job. Kept so existing code compiles. */
export interface WorkItem<TPayload = unknown> extends Entity {
  type: string;
  status: "pending" | "in_progress" | "done" | "failed";
  payload: TPayload;
}

export type ApiResponse<T> =
  | { ok: true; data: T }
  | { ok: false; error: { code: string; message: string } };

/** A page of results. `nextCursor` is opaque; absent when there are no more. */
export interface Page<T> {
  items: T[];
  nextCursor?: string;
}

export interface HelloResponse {
  message: string;
  timestamp: string; // ISO 8601
  timezone: string;
}

export interface EndpointStat {
  endpoint: string;
  method: string;
  callCount: number;
}

export interface EndpointMetrics {
  windowHours: number;
  endpoints: EndpointStat[];
}

/** Error codes used across the Worker, Admin, OAuth and MCP layers. */
export type ErrorCode =
  | "UNAUTHORIZED"
  | "FORBIDDEN"
  | "NOT_FOUND"
  | "VALIDATION_FAILED"
  | "WORKER_TYPE_FORBIDDEN"
  | "INVALID_MANIFEST"
  | "UNSUPPORTED_PROTOCOL_VERSION"
  | "WORKER_NOT_FOUND"
  | "JOB_NOT_FOUND"
  | "JOB_NOT_STARTABLE"
  | "RESULT_ALREADY_RECORDED"
  | "JOB_CANCELLED"
  | "PAYLOAD_TOO_LARGE"
  | "RATE_LIMITED"
  | "INTERNAL";

// ---------------------------------------------------------------------------
// Worker Protocol v1 — wire shapes (mirror schemas/v1/*.schema.json)
// ---------------------------------------------------------------------------

export const PROTOCOL_VERSION = "1.0" as const;
export const PROTOCOL_MAJOR = 1 as const;

/** Known values; unknown values from newer peers fall back per §1 of the spec. */
export type ExecutionMode = "sync" | "async" | "auto";
export type JobPriority = "high" | "normal";
export type CapabilityEffects = "none" | "read" | "write" | "destructive";

/** Namespaced, opaque-to-the-gateway extension data. */
export type Extensions = Record<string, Record<string, unknown>>;

/** A JSON Schema document (draft 2020-12). Kept loose on purpose. */
export type JsonSchema = Record<string, unknown>;

export interface CapabilityExecution {
  mode: ExecutionMode;
  expectedDurationMs: number;
  timeoutMs: number; // 1000 .. 86_400_000
  priority: JobPriority;
  idempotent?: boolean; // default false
  maxAttempts?: number; // 1..5, default 3
}

export interface CapabilityDescriptor {
  name: string; // ^[a-z][a-z0-9_]{0,35}$
  version: string; // semver
  title?: string;
  description: string; // written for the LLM
  inputSchema: JsonSchema; // root type: object
  outputSchema?: JsonSchema;
  execution: CapabilityExecution;
  effects: CapabilityEffects;
  extensions?: Extensions;
}

export interface WorkerIdentity {
  type: string; // ^[a-z][a-z0-9-]{0,22}[a-z0-9]$, not "gateway"
  instanceId: string;
  version: string;
  displayName?: string;
  description?: string;
}

export interface WorkerLimits {
  maxConcurrentJobs?: number; // default 1
  maxInputBytes?: number; // default/max 65_536
}

export interface WorkerManifest {
  protocolVersion: string; // "1.x"
  worker: WorkerIdentity;
  sdk?: { name: string; version: string };
  capabilities: CapabilityDescriptor[];
  limits?: WorkerLimits;
  extensions?: Extensions;
}

export interface AwsTemporaryCredentials {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken: string;
  expiresAt: string; // ISO 8601
}

export interface RejectedCapability {
  name: string;
  reason: string;
}

export interface WorkerQueues {
  high: string; // SQS queue URL
  normal: string;
}

export interface RegistrationResponse {
  protocolVersion: string;
  workerId: string; // wkr_<ULID>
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

export type WorkerRuntimeStatus = "ready" | "busy" | "draining";

export interface HeartbeatRequest {
  protocolVersion: string;
  status: WorkerRuntimeStatus;
  activeJobIds: string[];
  metrics?: Record<string, number>;
}

/** Known actions; unknown ones are ignored by workers. */
export type WorkerAction = "reregister" | "drain";

export interface HeartbeatResponse {
  protocolVersion: string;
  cancelledJobIds: string[];
  actions: WorkerAction[];
  credentialsExpireAt: string;
}

export interface CredentialsResponse {
  credentials: AwsTemporaryCredentials;
}

export interface DeregisterRequest {
  reason?: string;
}

export interface JobContext {
  requestedBy?: string; // e.g. "oauth-client:<clientId>"
  traceId?: string;
}

/** SQS message body. */
export interface JobMessage {
  protocolVersion: string;
  jobId: string; // job_<ULID>
  workerType: string;
  capability: string;
  capabilityVersion: string;
  priority: JobPriority;
  input: Record<string, unknown>;
  createdAt: string;
  deadlineAt: string;
  attempt: number;
  context?: JobContext;
  extensions?: Extensions;
}

export interface JobStartRequest {
  workerId: string;
  attempt: number;
}

export interface JobStartResponse {
  job: JobMessage;
  leaseExpiresAt: string;
}

export interface JobProgressRequest {
  workerId: string;
  progress?: number; // 0..1
  message?: string;
}

export interface JobError {
  code: string; // UPPER_SNAKE
  message: string;
  retryable?: boolean;
  details?: Record<string, unknown>;
}

export interface JobResultRequest {
  protocolVersion: string;
  workerId: string;
  status: "succeeded" | "failed";
  summary?: string; // ≤1000 chars, speakable
  output?: unknown; // summary + output ≤ 300 KB serialized
  error?: JobError; // required when failed
  extensions?: Extensions;
}

// ---------------------------------------------------------------------------
// Gateway domain records (DynamoDB-backed; returned by admin read APIs)
// ---------------------------------------------------------------------------

export type JobStatus = "queued" | "running" | "succeeded" | "failed" | "cancelled" | "expired";

export const TERMINAL_JOB_STATUSES: readonly JobStatus[] = ["succeeded", "failed", "cancelled", "expired"];

export interface Job {
  jobId: string;
  workerType: string;
  capability: string;
  capabilityVersion: string;
  priority: JobPriority;
  status: JobStatus;
  input: Record<string, unknown>;
  attempt: number;
  maxAttempts: number;
  createdAt: string;
  deadlineAt: string;
  startedAt?: string;
  completedAt?: string;
  workerId?: string;
  leaseExpiresAt?: string;
  progress?: number;
  progressMessage?: string;
  summary?: string;
  output?: unknown;
  error?: JobError;
  requestedBy?: string;
  expiresAt: string; // retention TTL (ISO); item is deleted after this
}

/** A job as shown in lists (no input/output bodies). */
export type JobSummary = Omit<Job, "input" | "output">;

export interface WorkerTypeRecord {
  workerType: string;
  typeKey: string; // first 10 hex of sha256(workerType)
  displayName?: string;
  description?: string;
  capabilities: CapabilityDescriptor[];
  manifestHash: string;
  queues: WorkerQueues;
  dlqUrl: string;
  firstRegisteredAt: string;
  lastRegisteredAt: string;
  extensions?: Extensions;
}

export interface WorkerRecord {
  workerId: string;
  workerType: string;
  instanceId: string;
  version: string;
  sdk?: { name: string; version: string };
  protocolVersion: string;
  status: WorkerRuntimeStatus | "offline" | "deregistered";
  registeredAt: string;
  lastHeartbeatAt: string;
  activeJobIds: string[];
  maxConcurrentJobs: number;
  tokenId: string;
  live: boolean; // lastHeartbeatAt within 3 × heartbeat interval
}

// ---------------------------------------------------------------------------
// Credentials / tokens (admin API)
// ---------------------------------------------------------------------------

/**
 * worker   — preshared worker token (ldm_wkr_…)
 * passcode — connection passcode entered on the OAuth authorize page (ldm_pass_…)
 */
export type TokenKind = "worker" | "passcode";

export interface TokenRecord {
  tokenId: string; // tok_<ULID>
  kind: TokenKind;
  label: string;
  prefix: string; // first 12 chars of the secret, for display
  allowedWorkerTypes?: string[]; // worker tokens only; absent = any type
  createdAt: string;
  expiresAt?: string;
  revokedAt?: string;
  lastUsedAt?: string;
}

export interface CreateTokenRequest {
  kind: TokenKind;
  label: string;
  allowedWorkerTypes?: string[];
  expiresAt?: string;
}

/** The only response that ever contains the secret. */
export interface CreateTokenResponse {
  token: string;
  record: TokenRecord;
}

export interface GatewaySettings {
  jobRetentionDays: number; // module config `job_retention_days`, default 7
  heartbeatIntervalSeconds: number;
  mcpSyncWaitSeconds: number; // bounded wait for tools/call, default 20
  mcpUrl: string;
  workerApiUrl: string;
}

// ---------------------------------------------------------------------------
// OAuth (MCP client connections)
// ---------------------------------------------------------------------------

export interface OAuthClientRecord {
  clientId: string;
  clientName?: string;
  redirectUris: string[];
  registeredVia: "dcr" | "admin";
  createdAt: string;
  lastUsedAt?: string;
  revokedAt?: string;
}

// ---------------------------------------------------------------------------
// MCP built-in tool outputs (structuredContent of gateway__* tools)
// ---------------------------------------------------------------------------

/** Returned when a tools/call outlives the bounded wait, and by gateway__get_job. */
export interface JobHandle {
  jobId: string;
  status: JobStatus;
  workerType: string;
  capability: string;
  progress?: number;
  progressMessage?: string;
  createdAt: string;
  deadlineAt: string;
}

export interface JobView extends JobHandle {
  summary?: string;
  output?: unknown;
  error?: JobError;
  completedAt?: string;
}

export interface WorkerTypeView {
  workerType: string;
  displayName?: string;
  description?: string;
  online: boolean;
  liveWorkers: number;
  tools: string[]; // MCP tool names
}

// ---------------------------------------------------------------------------
// Admin read API / dashboard metrics
// ---------------------------------------------------------------------------

export interface QueueDepth {
  workerType: string;
  high: number;
  normal: number;
  dlq: number;
  inFlight: number;
}

export interface JobCountsByStatus {
  queued: number;
  running: number;
  succeeded: number;
  failed: number;
  cancelled: number;
  expired: number;
}

export interface JobThroughputBucket {
  hour: string; // ISO hour, e.g. 2026-12-28T13
  workerType: string;
  succeeded: number;
  failed: number;
  expired: number;
  p50DurationMs: number;
  p95DurationMs: number;
}

export interface MetricsSummary {
  generatedAt: string;
  windowHours: number;
  workers: { total: number; live: number };
  queues: QueueDepth[];
  jobs: JobCountsByStatus;
  throughput: JobThroughputBucket[];
}
