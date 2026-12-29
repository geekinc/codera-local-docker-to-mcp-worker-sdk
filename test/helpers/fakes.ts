// Test doubles: an in-memory Worker API (as a fetch function) and an
// in-memory SQS transport whose long polls block until a message arrives,
// the test resolves them, or (in timed mode) the wait time passes.
import type { JobMessage, JobPriority, JobResultRequest } from "../../src/shared-types/index";
import type { SqsMessage, SqsTransport, SqsTransportConfig } from "../../src/sqs";

const ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
let idCounter = 0;
export function fakeUlid(): string {
  let n = ++idCounter;
  let s = "";
  for (let i = 0; i < 26; i++) {
    s = ALPHABET[n % 32] + s;
    n = Math.floor(n / 32);
  }
  return s;
}

export const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

export async function waitFor(cond: () => boolean, timeoutMs = 3000, what = "condition"): Promise<void> {
  const start = Date.now();
  while (!cond()) {
    if (Date.now() - start > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await sleep(5);
  }
}

// ---------------------------------------------------------------------------
// SQS
// ---------------------------------------------------------------------------

export const HIGH_URL = "https://sqs.test.local/000000000000/ldm-wq-test-high";
export const NORMAL_URL = "https://sqs.test.local/000000000000/ldm-wq-test-normal";

interface Stored {
  body: string;
  receiptHandle: string;
  priority: JobPriority;
}

interface PendingReceive {
  queueUrl: string;
  max: number;
  resolve: (m: SqsMessage[]) => void;
  reject: (e: unknown) => void;
  timer?: NodeJS.Timeout;
}

export interface SqsCall {
  op: "receive" | "delete" | "changeVisibility";
  queueUrl: string;
  max?: number;
  wait?: number;
  receiptHandle?: string;
  visibility?: number;
  at: number;
}

export class FakeSqs implements SqsTransport {
  readonly visible = new Map<string, Stored[]>([
    [HIGH_URL, []],
    [NORMAL_URL, []],
  ]);
  /** Received and not yet deleted or released. */
  readonly inflight = new Map<string, Stored & { queueUrl: string }>();
  readonly deleted: string[] = [];
  readonly calls: SqsCall[] = [];
  private pending: PendingReceive[] = [];
  private rh = 0;
  maxInflightSeen = 0;
  configs: SqsTransportConfig[] = [];
  /** manual: long polls wait until a push or resolveEmpty(); timed: also return [] after the wait time. A wait of 0 always returns at once. */
  constructor(public mode: "manual" | "timed" = "manual") {}

  factory = (cfg: SqsTransportConfig): SqsTransport => {
    this.configs.push(cfg);
    return this;
  };

  priorityOf(url: string): JobPriority {
    return url === HIGH_URL ? "high" : "normal";
  }

  /** Add messages to a queue (all at once), then serve pending receives. */
  push(queueUrl: string, ...bodies: string[]): string[] {
    const list = this.visible.get(queueUrl)!;
    const handles: string[] = [];
    for (const body of bodies) {
      const receiptHandle = `rh-${++this.rh}`;
      handles.push(receiptHandle);
      list.push({ body, receiptHandle, priority: this.priorityOf(queueUrl) });
    }
    this.serve(queueUrl);
    return handles;
  }

  pendingReceives(queueUrl: string): number {
    return this.pending.filter((p) => p.queueUrl === queueUrl).length;
  }

  receiveCalls(queueUrl: string): SqsCall[] {
    return this.calls.filter((c) => c.op === "receive" && c.queueUrl === queueUrl);
  }

  /** Complete pending receives on `queueUrl` with no messages (a long poll that timed out). */
  resolveEmpty(queueUrl: string): void {
    for (const p of this.pending.filter((x) => x.queueUrl === queueUrl)) this.finish(p, []);
  }

  private take(queueUrl: string, max: number): SqsMessage[] {
    const list = this.visible.get(queueUrl)!;
    const got = list.splice(0, max);
    for (const m of got) this.inflight.set(m.receiptHandle, { ...m, queueUrl });
    this.maxInflightSeen = Math.max(this.maxInflightSeen, this.inflight.size);
    return got.map((m) => ({ body: m.body, receiptHandle: m.receiptHandle }));
  }

  private serve(queueUrl: string): void {
    for (const p of this.pending.filter((x) => x.queueUrl === queueUrl)) {
      if (!this.visible.get(queueUrl)!.length) break;
      this.finish(p, this.take(queueUrl, p.max));
    }
  }

  private finish(p: PendingReceive, msgs: SqsMessage[]): void {
    this.pending = this.pending.filter((x) => x !== p);
    if (p.timer) clearTimeout(p.timer);
    p.resolve(msgs);
  }

  receive(queueUrl: string, max: number, wait: number, signal: AbortSignal): Promise<SqsMessage[]> {
    this.calls.push({ op: "receive", queueUrl, max, wait, at: Date.now() });
    if (signal.aborted) return Promise.reject(Object.assign(new Error("aborted"), { name: "AbortError" }));
    if (this.visible.get(queueUrl)!.length) return Promise.resolve(this.take(queueUrl, max));
    if (wait === 0) return Promise.resolve([]); // short poll: returns at once, as SQS does
    return new Promise((resolve, reject) => {
      const p: PendingReceive = { queueUrl, max, resolve, reject };
      if (this.mode === "timed") p.timer = setTimeout(() => this.finish(p, []), wait * 1000);
      this.pending.push(p);
      signal.addEventListener(
        "abort",
        () => {
          if (!this.pending.includes(p)) return;
          this.pending = this.pending.filter((x) => x !== p);
          if (p.timer) clearTimeout(p.timer);
          reject(Object.assign(new Error("aborted"), { name: "AbortError" }));
        },
        { once: true },
      );
    });
  }

  async delete(queueUrl: string, receiptHandle: string): Promise<void> {
    this.calls.push({ op: "delete", queueUrl, receiptHandle, at: Date.now() });
    this.inflight.delete(receiptHandle);
    this.deleted.push(receiptHandle);
  }

  async changeVisibility(queueUrl: string, receiptHandle: string, visibility: number): Promise<void> {
    this.calls.push({ op: "changeVisibility", queueUrl, receiptHandle, visibility, at: Date.now() });
    if (visibility === 0) {
      const m = this.inflight.get(receiptHandle);
      if (m) {
        this.inflight.delete(receiptHandle);
        this.visible.get(queueUrl)!.push({ body: m.body, receiptHandle: m.receiptHandle, priority: m.priority });
        this.serve(queueUrl);
      }
    }
  }

  releases(): SqsCall[] {
    return this.calls.filter((c) => c.op === "changeVisibility" && c.visibility === 0);
  }

  extensions(receiptHandle?: string): SqsCall[] {
    return this.calls.filter((c) => c.op === "changeVisibility" && (c.visibility ?? 0) > 0 && (!receiptHandle || c.receiptHandle === receiptHandle));
  }
}

// ---------------------------------------------------------------------------
// Worker API
// ---------------------------------------------------------------------------

export interface FakeJob {
  message: JobMessage;
  status: "queued" | "running" | "succeeded" | "failed" | "cancelled" | "expired";
  maxAttempts: number;
  workerId?: string;
  results: JobResultRequest[];
  progress: unknown[];
}

export interface RequestRecord {
  path: string;
  body: any;
  at: number;
}

type Override = (path: string, body: any) => { status: number; body?: unknown } | undefined;

export interface GatewayOptions {
  heartbeatIntervalSeconds?: number;
  visibilityTimeoutSeconds?: number;
  maxLongPollSeconds?: number;
  credentialsTtlMs?: number;
}

export class FakeGateway {
  readonly jobs = new Map<string, FakeJob>();
  readonly requests: RequestRecord[] = [];
  readonly cancelled = new Set<string>();
  readonly workerIds: string[] = [];
  overrides: Override[] = [];
  heartbeatActions: string[] = [];
  credentialsIssued = 0;

  constructor(public opts: GatewayOptions = {}) {}

  creds() {
    this.credentialsIssued++;
    return {
      accessKeyId: `ASIATEST${this.credentialsIssued}`,
      secretAccessKey: "secret",
      sessionToken: "session",
      expiresAt: new Date(Date.now() + (this.opts.credentialsTtlMs ?? 3_600_000)).toISOString(),
    };
  }

  /** Create a queued job and return its SQS body. */
  job(capability: string, input: Record<string, unknown>, o: { priority?: JobPriority; timeoutMs?: number; maxAttempts?: number; version?: string } = {}): { jobId: string; body: string } {
    const jobId = `job_${fakeUlid()}`;
    const now = Date.now();
    const message: JobMessage = {
      protocolVersion: "1.0",
      jobId,
      workerType: "echo",
      capability,
      capabilityVersion: o.version ?? "1.0.0",
      priority: o.priority ?? "high",
      input,
      createdAt: new Date(now).toISOString(),
      deadlineAt: new Date(now + (o.timeoutMs ?? 60_000)).toISOString(),
      attempt: 1,
    };
    this.jobs.set(jobId, { message, status: "queued", maxAttempts: o.maxAttempts ?? 3, results: [], progress: [] });
    return { jobId, body: JSON.stringify(message) };
  }

  calls(pathPart: string): RequestRecord[] {
    return this.requests.filter((r) => r.path.includes(pathPart));
  }

  fetch = async (url: string, init: RequestInit): Promise<Response> => {
    const path = new URL(url).pathname.replace(/^\/prod/, "");
    const body = init.body ? JSON.parse(String(init.body)) : undefined;
    this.requests.push({ path, body, at: Date.now() });
    for (const o of this.overrides) {
      const r = o(path, body);
      if (r) return this.respond(r.status, r.body);
    }
    return this.route(path, body);
  };

  private respond(status: number, data?: unknown): Response {
    if (status === 204) return new Response(null, { status: 204 });
    const payload = status < 300 ? { ok: true, data } : data ?? { ok: false, error: { code: "INTERNAL", message: "error" } };
    return new Response(JSON.stringify(payload), { status, headers: { "content-type": "application/json" } });
  }

  private err(status: number, code: string, message = code): Response {
    return this.respond(status, { ok: false, error: { code, message } });
  }

  private route(path: string, body: any): Response {
    let m: RegExpExecArray | null;
    if (path === "/v1/workers/register") {
      const workerId = `wkr_${fakeUlid()}`;
      this.workerIds.push(workerId);
      return this.respond(201, {
        protocolVersion: "1.0",
        workerId,
        workerType: body.worker.type,
        accepted: body.capabilities.map((c: { name: string }) => c.name),
        rejected: [],
        queues: { high: HIGH_URL, normal: NORMAL_URL },
        region: "us-east-1",
        credentials: this.creds(),
        heartbeatIntervalSeconds: this.opts.heartbeatIntervalSeconds ?? 30,
        visibilityTimeoutSeconds: this.opts.visibilityTimeoutSeconds ?? 60,
        maxLongPollSeconds: this.opts.maxLongPollSeconds ?? 20,
      });
    }
    if (/^\/v1\/workers\/([^/]+)\/heartbeat$/.test(path)) {
      const ids: string[] = body.activeJobIds ?? [];
      const actions = this.heartbeatActions;
      this.heartbeatActions = [];
      return this.respond(200, {
        protocolVersion: "1.0",
        cancelledJobIds: ids.filter((id) => this.cancelled.has(id)),
        actions,
        credentialsExpireAt: new Date(Date.now() + 3_600_000).toISOString(),
      });
    }
    if (/^\/v1\/workers\/([^/]+)\/credentials$/.test(path)) return this.respond(200, { credentials: this.creds() });
    if (/^\/v1\/workers\/([^/]+)\/deregister$/.test(path)) return this.respond(204);
    if ((m = /^\/v1\/jobs\/([^/]+)\/start$/.exec(path))) {
      const job = this.jobs.get(m[1]!);
      if (!job) return this.err(404, "JOB_NOT_FOUND");
      if (job.status !== "queued") return this.err(409, "JOB_NOT_STARTABLE");
      if (job.results.length || job.workerId) job.message = { ...job.message, attempt: job.message.attempt + 1 };
      job.status = "running";
      job.workerId = body.workerId;
      return this.respond(200, { job: job.message, leaseExpiresAt: new Date(Date.now() + 90_000).toISOString() });
    }
    if ((m = /^\/v1\/jobs\/([^/]+)\/progress$/.exec(path))) {
      const job = this.jobs.get(m[1]!);
      if (!job) return this.err(404, "JOB_NOT_FOUND");
      if (job.status === "cancelled") return this.err(409, "JOB_CANCELLED");
      job.progress.push(body);
      return this.respond(200, { leaseExpiresAt: new Date(Date.now() + 90_000).toISOString() });
    }
    if ((m = /^\/v1\/jobs\/([^/]+)\/result$/.exec(path))) {
      const job = this.jobs.get(m[1]!);
      if (!job) return this.err(404, "JOB_NOT_FOUND");
      const r = body as JobResultRequest;
      const bytes = (r.summary !== undefined ? Buffer.byteLength(JSON.stringify(r.summary)) : 0) + ("output" in r ? Buffer.byteLength(JSON.stringify(r.output ?? null)) : 0);
      if (bytes > 307_200) return this.err(413, "PAYLOAD_TOO_LARGE");
      if (job.status === "cancelled" || job.status === "expired") return this.err(409, "JOB_CANCELLED");
      if (job.status !== "running") return this.err(409, "RESULT_ALREADY_RECORDED");
      job.results.push(r);
      if (r.status === "failed" && r.error?.retryable === true && job.message.attempt < job.maxAttempts) {
        job.status = "queued";
        return this.respond(200, { requeued: true });
      }
      job.status = r.status;
      return this.respond(200, { requeued: false });
    }
    return this.err(404, "NOT_FOUND");
  }
}

export const ECHO_CAP = {
  name: "echo",
  version: "1.0.0",
  title: "Echo",
  description: "Returns its input unchanged.",
  inputSchema: { type: "object", properties: { text: { type: "string" } } },
  outputSchema: { type: "object" },
  execution: { mode: "sync" as const, expectedDurationMs: 50, timeoutMs: 15000, priority: "high" as const, idempotent: true },
  effects: "none" as const,
};

export const SLOW_CAP = {
  name: "slow",
  version: "1.0.0",
  description: "Waits until released by the test.",
  inputSchema: { type: "object" },
  execution: { mode: "async" as const, expectedDurationMs: 5000, timeoutMs: 900000, priority: "normal" as const, idempotent: false },
  effects: "write" as const,
};

/** A promise you resolve from outside. */
export function deferred<T = void>(): { promise: Promise<T>; resolve: (v: T) => void; reject: (e: unknown) => void } {
  let resolve!: (v: T) => void;
  let reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}
