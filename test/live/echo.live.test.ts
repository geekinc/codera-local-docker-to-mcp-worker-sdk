// Live integration test against a deployed gateway (`npm run test:live`).
//
//   LDM_API_URL=https://<api-id>.execute-api.<region>.amazonaws.com/prod \
//   LDM_ADMIN_KEY=<admin key> npm run test:live
//
// Skipped unless both variables are set. It creates a worker token limited to
// type `echo` (admin API), runs the example echo worker in-process, submits
// jobs through POST /v1/admin/jobs, waits for them to succeed, and finally
// stops the worker and revokes the token. It prints no secrets.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { JobDoneEvent, JobFailedEvent, Worker } from "@local-docker-to-mcp/worker-sdk";
import { createEchoWorker } from "../../examples/echo-worker/index";

const API_URL = (process.env.LDM_API_URL ?? "").replace(/\/+$/, "");
const ADMIN_KEY = process.env.LDM_ADMIN_KEY ?? "";
const enabled = API_URL !== "" && ADMIN_KEY !== "";

const out = (msg: string, fields: Record<string, unknown> = {}) => process.stdout.write(`${JSON.stringify({ live: msg, ...fields })}\n`);

async function call(path: string, body: unknown, auth: string): Promise<{ status: number; json: any }> {
  const res = await fetch(`${API_URL}${path}`, {
    method: "POST",
    headers: { "content-type": "application/json", authorization: `Bearer ${auth}` },
    body: JSON.stringify(body),
  });
  const json = res.status === 204 ? {} : await res.json().catch(() => ({}));
  return { status: res.status, json };
}

describe.skipIf(!enabled)("live: echo worker against the deployed gateway", () => {
  let tokenId: string | undefined;
  let workerToken = "";
  let worker: Worker | undefined;
  const done = new Map<string, JobDoneEvent>();
  const failed = new Map<string, JobFailedEvent>();
  const waiters = new Set<() => void>();
  const notify = () => waiters.forEach((w) => w());

  async function waitForJob(jobId: string, timeoutMs = 60_000): Promise<JobDoneEvent> {
    const start = Date.now();
    while (!done.has(jobId)) {
      if (failed.has(jobId)) throw new Error(`job ${jobId} failed: ${JSON.stringify(failed.get(jobId)!.error)}`);
      if (Date.now() - start > timeoutMs) throw new Error(`no result for ${jobId} within ${timeoutMs} ms`);
      await new Promise<void>((r) => {
        const t = setTimeout(done_, 1000);
        function done_() {
          clearTimeout(t);
          waiters.delete(done_);
          r();
        }
        waiters.add(done_);
      });
    }
    return done.get(jobId)!;
  }

  async function submit(capability: string, input: Record<string, unknown>, priority?: "high" | "normal") {
    const r = await call("/v1/admin/jobs", { workerType: "echo", capability, input, ...(priority ? { priority } : {}) }, ADMIN_KEY);
    if (r.status !== 201) throw new Error(`enqueue failed: ${r.status} ${JSON.stringify(r.json.error)}`);
    return r.json.data as { jobId: string; priority: string };
  }

  beforeAll(async () => {
    const t = await call("/v1/admin/tokens", { kind: "worker", label: "sdk live test", allowedWorkerTypes: ["echo"] }, ADMIN_KEY);
    if (t.status !== 201) throw new Error(`create token failed: ${t.status} ${JSON.stringify(t.json.error)}`);
    tokenId = t.json.data.record.tokenId;
    workerToken = t.json.data.token;
    out("worker token created", { tokenId });

    worker = createEchoWorker({ apiUrl: API_URL, token: workerToken, instanceId: `sdk-live-${process.pid}`, handleSignals: false, logLevel: "warn" });
    worker.on("job:done", (e) => {
      done.set(e.jobId, e);
      notify();
    });
    worker.on("job:failed", (e) => {
      failed.set(e.jobId, e);
      notify();
    });
    worker.on("error", (e) => out("worker error", { error: e.message }));
    const registered = new Promise((r) => worker!.once("registered", r));
    await worker.start();
    out("worker registered", { workerId: worker.workerId, registered: await registered });
  });

  afterAll(async () => {
    await worker?.stop();
    if (tokenId) {
      const r = await call(`/v1/admin/tokens/${tokenId}/revoke`, {}, ADMIN_KEY).catch(() => ({ status: 0 }));
      out("worker token revoked", { tokenId, status: r.status });
    }
  });

  it("runs an echo job end to end; a second result post is refused", async () => {
    const input = { text: `hello from the sdk live test ${Date.now()}` };
    const job = await submit("echo", input);
    const ev = await waitForJob(job.jobId);
    expect(ev.output).toEqual(input);
    expect(ev.summary).toBe(`Echo: ${input.text}`);
    const again = await call(`/v1/jobs/${job.jobId}/result`, { protocolVersion: "1.0", workerId: worker!.workerId, status: "succeeded", output: input }, workerToken);
    expect(again.status).toBe(409);
    expect(again.json.error.code).toBe("RESULT_ALREADY_RECORDED");
  });

  it("round trip of a high-priority echo job on an idle worker is well under 2 s", async () => {
    const samples: number[] = [];
    for (let i = 0; i < 5; i++) {
      await new Promise((r) => setTimeout(r, 1500)); // idle: both long polls waiting
      const t0 = Date.now();
      const job = await submit("echo", { text: `rtt ${i}` }, "high");
      const enqueuedMs = Date.now() - t0;
      await waitForJob(job.jobId, 30_000);
      const rtt = Date.now() - t0;
      samples.push(rtt);
      out("high-priority round trip", { sample: i + 1, roundTripMs: rtt, enqueueCallMs: enqueuedMs, jobDurationMs: done.get(job.jobId)!.durationMs });
    }
    const sorted = [...samples].sort((a, b) => a - b);
    const median = sorted[Math.floor(sorted.length / 2)]!;
    out("high-priority round trip summary", { samples, medianMs: median, maxMs: sorted.at(-1) });
    expect(median).toBeLessThan(2000);
  });

  it("runs an async normal-priority sleep job with progress", async () => {
    const job = await submit("sleep", { seconds: 2 });
    expect(job.priority).toBe("normal");
    const ev = await waitForJob(job.jobId, 60_000);
    expect(ev.output).toEqual({ sleptSeconds: 2 });
  });
});
