// Registration (§4), heartbeat / credentials / deregister (§5), errors (§8).
import { describe, expect, it } from "vitest";
import { ApiError, createWorker, silentLogger, WorkerConfigError, type WorkerError } from "../src/index";
import { ApiClient } from "../src/http";
import { backoffDelay, MAX_BACKOFF_MS } from "../src/util";
import { SDK_VERSION } from "../src/version";
import { ECHO_CAP, HIGH_URL, NORMAL_URL, SLOW_CAP, sleep, waitFor } from "./helpers/fakes";
import { harness } from "./helpers/setup";

describe("registration", () => {
  it("builds the manifest from the declared capabilities and registers", async () => {
    const h = harness({}, { displayName: "Echo", description: "Echo worker", maxConcurrentJobs: 4, extensions: { "com.example.test": { a: 1 } } });
    h.worker.capability(ECHO_CAP, () => ({}));
    const registered: any[] = [];
    h.worker.on("registered", (e) => registered.push(e));
    await h.worker.start();
    const [reg] = h.gw.calls("/v1/workers/register");
    expect(reg!.body).toEqual({
      protocolVersion: "1.0",
      worker: { type: "echo", instanceId: "test-1", version: "1.0.0", displayName: "Echo", description: "Echo worker" },
      sdk: { name: "@local-docker-to-mcp/worker-sdk", version: SDK_VERSION },
      capabilities: [ECHO_CAP],
      limits: { maxConcurrentJobs: 4 },
      extensions: { "com.example.test": { a: 1 } },
    });
    expect(registered).toMatchObject([{ workerId: h.worker.workerId, accepted: ["echo"], rejected: [], reregistration: false }]);
    expect(h.sqs.configs[0]!.region).toBe("us-east-1");
    expect(h.sqs.configs[0]!.credentials().accessKeyId).toBe("ASIATEST1");
  });

  it("fails fast on an invalid capability with a clear error", () => {
    const h = harness();
    expect(() => h.worker.capability({ ...ECHO_CAP, name: "Bad-Name" }, () => ({}))).toThrow(/capability "Bad-Name" is invalid: \/name must match pattern/);
    expect(() => h.worker.capability({ ...ECHO_CAP, inputSchema: { type: "array" } as any }, () => ({}))).toThrow(WorkerConfigError);
    expect(() => h.worker.capability({ ...ECHO_CAP, outputSchema: { type: "nonsense" } }, () => ({}))).toThrow(/outputSchema does not compile/);
    h.worker.capability(ECHO_CAP, () => ({}));
    expect(() => h.worker.capability(ECHO_CAP, () => ({}))).toThrow(/declared twice/);
  });

  it("fails fast on bad options", () => {
    const base = { apiUrl: "https://x.example/prod", token: "t", type: "echo", version: "1", logger: silentLogger, handleSignals: false };
    expect(() => createWorker({ ...base, type: "gateway" })).toThrow(WorkerConfigError);
    expect(() => createWorker({ ...base, type: "Bad" })).toThrow(/type must match/);
    expect(() => createWorker({ ...base, apiUrl: "nope" })).toThrow(/apiUrl/);
    expect(() => createWorker({ ...base, token: "" })).toThrow(/token/);
    expect(() => createWorker({ ...base, instanceId: "has space" })).toThrow(/instanceId/);
    expect(() => createWorker({ ...base, maxConcurrentJobs: 0 })).toThrow(/maxConcurrentJobs/);
    expect(createWorker(base).instanceId).toMatch(/^[A-Za-z0-9._-]{1,64}$/);
  });

  it("start() rejects without capabilities, and when registration is refused", async () => {
    const h = harness();
    await expect(h.worker.start()).rejects.toThrow(/at least one capability/);
    const h2 = harness();
    h2.worker.capability(ECHO_CAP, () => ({}));
    h2.gw.overrides.push((p) => (p.endsWith("/register") ? { status: 403, body: { ok: false, error: { code: "WORKER_TYPE_FORBIDDEN", message: "no" } } } : undefined));
    const err = await h2.worker.start().catch((e) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect(err).toMatchObject({ status: 403, code: "WORKER_TYPE_FORBIDDEN" });
    expect(h2.gw.calls("/register")).toHaveLength(1); // 4xx is not retried
  });

  it("reports rejected capabilities through the logger and the error event", async () => {
    const warnings: string[] = [];
    const h = harness({}, { logger: { ...silentLogger, error: (m) => warnings.push(m) } });
    h.worker.capability(ECHO_CAP, () => ({}));
    h.worker.capability(SLOW_CAP, () => ({}));
    h.gw.overrides.push((p, body) => {
      if (!p.endsWith("/register")) return undefined;
      return {
        status: 201,
        body: {
          protocolVersion: "1.0", workerId: "wkr_01JG0000000000000000000001", workerType: body.worker.type,
          accepted: ["echo"], rejected: [{ name: "slow", reason: "inputSchema root must be type object" }],
          queues: { high: HIGH_URL, normal: NORMAL_URL }, region: "us-east-1", credentials: h.gw.creds(),
          heartbeatIntervalSeconds: 30, visibilityTimeoutSeconds: 60, maxLongPollSeconds: 20,
        },
      };
    });
    const errors: WorkerError[] = [];
    h.worker.on("error", (e) => errors.push(e as WorkerError));
    await h.worker.start();
    expect(errors[0]).toMatchObject({ code: "CAPABILITY_REJECTED", fatal: false });
    expect(errors[0]!.message).toContain("slow (inputSchema root must be type object)");
    expect(warnings.some((w) => w.includes("rejected"))).toBe(true);
  });

  it("re-registers on the heartbeat action reregister", async () => {
    const h = harness({ heartbeatIntervalSeconds: 0.05 });
    h.worker.capability(ECHO_CAP, () => ({}));
    const regs: any[] = [];
    h.worker.on("registered", (e) => regs.push(e));
    await h.worker.start();
    const first = h.worker.workerId;
    h.gw.heartbeatActions = ["reregister"];
    await waitFor(() => regs.length === 2, 1000);
    expect(regs[1]).toMatchObject({ reregistration: true });
    expect(h.worker.workerId).not.toBe(first);
    await waitFor(() => h.gw.calls(`/v1/workers/${h.worker.workerId}/heartbeat`).length > 0, 1000, "heartbeat with new id");
  });

  it("re-registers on 404 WORKER_NOT_FOUND from a heartbeat", async () => {
    const h = harness({ heartbeatIntervalSeconds: 0.05 });
    h.worker.capability(ECHO_CAP, () => ({}));
    await h.worker.start();
    const first = h.worker.workerId!;
    h.gw.overrides.push((p) => (p.includes(first) ? { status: 404, body: { ok: false, error: { code: "WORKER_NOT_FOUND", message: "register again" } } } : undefined));
    await waitFor(() => h.gw.calls("/register").length === 2, 1000);
    expect(h.worker.workerId).not.toBe(first);
  });

  it("keeps the message and re-registers when /start returns WORKER_NOT_FOUND", async () => {
    const h = harness();
    h.worker.capability(ECHO_CAP, () => ({ output: {} }));
    await h.worker.start();
    await waitFor(() => h.sqs.pendingReceives(HIGH_URL) === 1);
    let once = true;
    h.gw.overrides.push((p) => {
      if (p.endsWith("/start") && once) {
        once = false;
        return { status: 404, body: { ok: false, error: { code: "WORKER_NOT_FOUND", message: "register again" } } };
      }
      return undefined;
    });
    const { jobId, body } = h.gw.job("echo", {});
    const [rh] = h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.calls("/register").length === 2, 1000, "re-registration");
    expect(h.sqs.releases().map((c) => c.receiptHandle)).toContain(rh);
    // Re-delivered and run under the new registration.
    await waitFor(() => h.gw.jobs.get(jobId)!.status === "succeeded", 2000, "job done");
    expect(h.sqs.deleted.filter((d) => d === rh)).toHaveLength(1);
  });
});

describe("heartbeat and credentials", () => {
  it("heartbeats at the server's interval with status and activeJobIds", async () => {
    const h = harness({ heartbeatIntervalSeconds: 0.05 }, { maxConcurrentJobs: 1 });
    let release!: () => void;
    h.worker.capability(SLOW_CAP, () => new Promise<{ output: object }>((r) => (release = () => r({ output: {} }))));
    await h.worker.start();
    await waitFor(() => h.gw.calls("/heartbeat").length >= 2, 1000);
    expect(h.gw.calls("/heartbeat")[0]!.body).toMatchObject({ protocolVersion: "1.0", status: "ready", activeJobIds: [] });
    const { jobId, body } = h.gw.job("slow", {});
    h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.calls("/heartbeat").some((c) => c.body.activeJobIds.includes(jobId) && c.body.status === "busy"), 1000);
    release();
  });

  it("refreshes credentials when fewer than 5 minutes remain", async () => {
    const h = harness({ heartbeatIntervalSeconds: 0.05, credentialsTtlMs: 4 * 60_000 });
    h.worker.capability(ECHO_CAP, () => ({}));
    await h.worker.start();
    expect(h.sqs.configs[0]!.credentials().accessKeyId).toBe("ASIATEST1");
    await waitFor(() => h.gw.calls("/credentials").length >= 1, 1000);
    await waitFor(() => h.sqs.configs[0]!.credentials().accessKeyId !== "ASIATEST1", 1000);
    expect(h.sqs.configs).toHaveLength(1); // same transport, new credentials in place
  });

  it("does not refresh credentials with more than 5 minutes left", async () => {
    const h = harness({ heartbeatIntervalSeconds: 0.05 });
    h.worker.capability(ECHO_CAP, () => ({}));
    await h.worker.start();
    await waitFor(() => h.gw.calls("/heartbeat").length >= 3, 1000);
    expect(h.gw.calls("/credentials")).toHaveLength(0);
  });

  it("stops polling and emits a fatal error on 401 (token revoked)", async () => {
    const h = harness({ heartbeatIntervalSeconds: 0.05 });
    h.worker.capability(ECHO_CAP, () => ({}));
    const errors: WorkerError[] = [];
    const stopped: unknown[] = [];
    h.worker.on("error", (e) => errors.push(e as WorkerError));
    h.worker.on("stopped", (e) => stopped.push(e));
    await h.worker.start();
    await waitFor(() => h.sqs.pendingReceives(HIGH_URL) === 1);
    h.gw.overrides.push((p) => (p.includes("/heartbeat") ? { status: 401, body: { ok: false, error: { code: "UNAUTHORIZED", message: "revoked" } } } : undefined));
    await waitFor(() => stopped.length === 1, 2000, "stopped");
    expect(errors[0]).toMatchObject({ code: "UNAUTHORIZED", fatal: true });
    expect(h.sqs.pendingReceives(HIGH_URL) + h.sqs.pendingReceives(NORMAL_URL)).toBe(0);
    const n = h.sqs.receiveCalls(HIGH_URL).length;
    await sleep(100);
    expect(h.sqs.receiveCalls(HIGH_URL)).toHaveLength(n);
  });

  it("drains and deregisters on the heartbeat action drain", async () => {
    const h = harness({ heartbeatIntervalSeconds: 0.05 });
    h.worker.capability(ECHO_CAP, () => ({}));
    const stopped: any[] = [];
    h.worker.on("stopped", (e) => stopped.push(e));
    await h.worker.start();
    h.gw.heartbeatActions = ["drain"];
    await waitFor(() => stopped.length === 1, 2000);
    expect(stopped[0]).toEqual({ reason: "drain" });
    expect(h.gw.calls("/deregister")[0]!.body).toEqual({ reason: "drain" });
  });

  it("logs errors when nobody listens to the error event (no throw)", async () => {
    const logged: string[] = [];
    const h = harness({ heartbeatIntervalSeconds: 0.05 }, { logger: { ...silentLogger, error: (m) => logged.push(m) } });
    h.worker.capability(ECHO_CAP, () => ({}));
    await h.worker.start();
    h.gw.overrides.push((p) => (p.includes("/heartbeat") ? { status: 401, body: { ok: false, error: { code: "UNAUTHORIZED", message: "revoked" } } } : undefined));
    await waitFor(() => logged.some((m) => m.includes("worker stopped")), 2000);
  });

  it("installs SIGTERM/SIGINT handlers by default and removes them on stop", async () => {
    const before = process.listenerCount("SIGTERM");
    const h = harness({}, { handleSignals: true });
    h.worker.capability(ECHO_CAP, () => ({}));
    await h.worker.start();
    expect(process.listenerCount("SIGTERM")).toBe(before + 1);
    expect(process.listenerCount("SIGINT")).toBeGreaterThan(0);
    await h.worker.stop();
    expect(process.listenerCount("SIGTERM")).toBe(before);
  });
});

describe("Worker API client backoff (§8)", () => {
  const client = (fetchImpl: any) => new ApiClient({ apiUrl: "https://api.test.local/prod", token: "t", fetch: fetchImpl, logger: silentLogger, random: () => 0 });
  const json = (status: number, body: unknown, headers: Record<string, string> = {}) => new Response(JSON.stringify(body), { status, headers });

  it("retries 5xx, 429 and network errors, then succeeds", async () => {
    const answers = [
      () => json(503, { ok: false, error: { code: "INTERNAL", message: "x" } }),
      () => json(429, { ok: false, error: { code: "RATE_LIMITED", message: "x" } }),
      () => {
        throw new TypeError("fetch failed");
      },
      () => json(200, { ok: true, data: { fine: true } }),
    ];
    let i = 0;
    const c = client(async () => answers[i++]!());
    await expect(c.post("/v1/x", {})).resolves.toEqual({ fine: true });
    expect(i).toBe(4);
  });

  it("does not retry other 4xx and exposes the gateway error code", async () => {
    let i = 0;
    const c = client(async () => {
      i++;
      return json(409, { ok: false, error: { code: "JOB_NOT_STARTABLE", message: "taken" } });
    });
    const err = await c.post("/v1/x", {}).catch((e) => e);
    expect(err).toMatchObject({ status: 409, code: "JOB_NOT_STARTABLE", transient: false });
    expect(i).toBe(1);
  });

  it("gives up after the retry budget", async () => {
    let i = 0;
    const c = client(async () => {
      i++;
      return json(500, { ok: false, error: { code: "INTERNAL", message: "x" } });
    });
    await expect(c.post("/v1/x", {}, { retries: 2 })).rejects.toMatchObject({ status: 500 });
    expect(i).toBe(3);
  });

  it("sends the bearer token and JSON; treats 204 as success", async () => {
    let seen: RequestInit | undefined;
    const c = client(async (_u: string, init: RequestInit) => {
      seen = init;
      return new Response(null, { status: 204 });
    });
    await expect(c.post("/v1/workers/w/deregister", { reason: "shutdown" })).resolves.toBeUndefined();
    expect((seen!.headers as Record<string, string>).authorization).toBe("Bearer t");
    expect(seen!.body).toBe('{"reason":"shutdown"}');
  });

  it("full jitter: delays are uniform in [0, min(30 s, 250 ms · 2^n))", () => {
    expect(backoffDelay(0, () => 0.999)).toBeLessThan(250);
    expect(backoffDelay(3, () => 0.5)).toBe(1000);
    expect(backoffDelay(20, () => 0.999)).toBeLessThan(MAX_BACKOFF_MS);
    expect(backoffDelay(20, () => 0)).toBe(0);
    expect(MAX_BACKOFF_MS).toBe(30_000);
  });
});
