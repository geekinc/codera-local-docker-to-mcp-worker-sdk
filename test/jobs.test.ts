// Protocol §7 job execution: start, validation, handler, visibility, results.
import { describe, expect, it } from "vitest";
import { JobAbortedError, JobError, type JobContext } from "../src/index";
import { deferred, ECHO_CAP, HIGH_URL, NORMAL_URL, SLOW_CAP, sleep, waitFor } from "./helpers/fakes";
import { harness } from "./helpers/setup";

async function ready(h: ReturnType<typeof harness>) {
  await h.worker.start();
  await waitFor(() => h.sqs.pendingReceives(HIGH_URL) === 1 && h.sqs.pendingReceives(NORMAL_URL) === 1, 1000, "polling");
}

describe("job execution", () => {
  it("starts, runs and posts a succeeded result, then deletes the message", async () => {
    const h = harness();
    let seen: { input: unknown; ctx: JobContext } | undefined;
    h.worker.capability(ECHO_CAP, (input, ctx) => {
      seen = { input, ctx };
      return { output: input, summary: "Echo: hi" };
    });
    const done: unknown[] = [];
    h.worker.on("job:done", (e) => done.push(e));
    await ready(h);
    const { jobId, body } = h.gw.job("echo", { text: "hi" });
    const [rh] = h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.sqs.deleted.includes(rh!), 1000, "delete");
    const job = h.gw.jobs.get(jobId)!;
    expect(job.status).toBe("succeeded");
    expect(job.results[0]).toEqual({ protocolVersion: "1.0", workerId: h.worker.workerId, status: "succeeded", output: { text: "hi" }, summary: "Echo: hi" });
    expect(h.gw.calls(`/v1/jobs/${jobId}/start`)[0]!.body).toEqual({ workerId: h.worker.workerId, attempt: 1 });
    expect(seen!.input).toEqual({ text: "hi" });
    expect(seen!.ctx).toMatchObject({ jobId, attempt: 1, priority: "high", capability: "echo", capabilityVersion: "1.0.0" });
    expect(seen!.ctx.deadline).toBeInstanceOf(Date);
    expect(seen!.ctx.signal.aborted).toBe(false);
    expect(done).toMatchObject([{ jobId, capability: "echo", summary: "Echo: hi" }]);
  });

  it("deletes the message and skips the job when /start returns 409", async () => {
    const h = harness();
    let calls = 0;
    h.worker.capability(ECHO_CAP, () => {
      calls++;
      return {};
    });
    await ready(h);
    const { jobId, body } = h.gw.job("echo", {});
    h.gw.jobs.get(jobId)!.status = "succeeded";
    const [rh] = h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.sqs.deleted.includes(rh!), 1000);
    expect(calls).toBe(0);
  });

  it("deletes the message when /start returns 404 JOB_NOT_FOUND", async () => {
    const h = harness();
    h.worker.capability(ECHO_CAP, () => ({}));
    await ready(h);
    const [rh] = h.sqs.push(HIGH_URL, JSON.stringify({ jobId: "job_01JG0000000000000000000000", attempt: 1 }));
    await waitFor(() => h.sqs.deleted.includes(rh!), 1000);
  });

  it("drops a message that is not a job message", async () => {
    const h = harness();
    h.worker.capability(ECHO_CAP, () => ({}));
    await ready(h);
    const [rh] = h.sqs.push(HIGH_URL, "not json");
    await waitFor(() => h.sqs.deleted.includes(rh!), 1000);
    expect(h.gw.calls("/start")).toHaveLength(0);
  });

  it("fails with INVALID_INPUT (non-retryable) when the input does not match inputSchema", async () => {
    const h = harness();
    let calls = 0;
    h.worker.capability({ ...ECHO_CAP, inputSchema: { type: "object", properties: { text: { type: "string" } }, required: ["text"] } }, () => {
      calls++;
      return {};
    });
    await ready(h);
    const { jobId, body } = h.gw.job("echo", { text: 5 });
    h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.jobs.get(jobId)!.status === "failed", 1000);
    expect(h.gw.jobs.get(jobId)!.results[0]!.error).toMatchObject({ code: "INVALID_INPUT", retryable: false });
    expect(calls).toBe(0);
  });

  it("fails with OUTPUT_SCHEMA_MISMATCH when the output does not match outputSchema", async () => {
    const h = harness();
    h.worker.capability({ ...ECHO_CAP, outputSchema: { type: "object", required: ["answer"] } }, () => ({ output: { other: 1 } }));
    await ready(h);
    const { jobId, body } = h.gw.job("echo", {});
    h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.jobs.get(jobId)!.status === "failed", 1000);
    expect(h.gw.jobs.get(jobId)!.results[0]!.error).toMatchObject({ code: "OUTPUT_SCHEMA_MISMATCH", retryable: false });
  });

  it("truncates a summary over 1000 characters", async () => {
    const h = harness();
    h.worker.capability(ECHO_CAP, () => ({ output: {}, summary: "x".repeat(1500) }));
    await ready(h);
    const { jobId, body } = h.gw.job("echo", {});
    h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.jobs.get(jobId)!.status === "succeeded", 1000);
    expect([...h.gw.jobs.get(jobId)!.results[0]!.summary!]).toHaveLength(1000);
  });
});

describe("results over the size limit (§7)", () => {
  it("posts OUTPUT_TOO_LARGE instead of a result over 300 KB", async () => {
    const h = harness();
    h.worker.capability(ECHO_CAP, () => ({ output: { blob: "x".repeat(310_000) }, summary: "big" }));
    const failed: unknown[] = [];
    h.worker.on("job:failed", (e) => failed.push(e));
    await ready(h);
    const { jobId, body } = h.gw.job("echo", {});
    const [rh] = h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.sqs.deleted.includes(rh!), 1000);
    const posts = h.gw.calls(`/v1/jobs/${jobId}/result`);
    expect(posts).toHaveLength(1); // the large body is never sent
    expect(posts[0]!.body).toMatchObject({ status: "failed", error: { code: "OUTPUT_TOO_LARGE", retryable: false } });
    expect(posts[0]!.body.output).toBeUndefined();
    expect(failed).toMatchObject([{ jobId, error: { code: "OUTPUT_TOO_LARGE" }, posted: true, requeued: false }]);
  });

  it("counts summary + output with the gateway's byte measure (just under the limit passes)", async () => {
    const h = harness();
    // {"blob":"…"} = 11 bytes of wrapping; "s" summary = 3 bytes.
    h.worker.capability(ECHO_CAP, () => ({ output: { blob: "x".repeat(307_200 - 11 - 3) }, summary: "s" }));
    await ready(h);
    const { jobId, body } = h.gw.job("echo", {});
    h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.jobs.get(jobId)!.status !== "queued" && h.gw.jobs.get(jobId)!.status !== "running", 2000);
    expect(h.gw.jobs.get(jobId)!.status).toBe("succeeded");
  });

  it("turns a 413 from the gateway into an OUTPUT_TOO_LARGE failure", async () => {
    const h = harness();
    h.worker.capability(ECHO_CAP, () => ({ output: { ok: true } }));
    let first = true;
    h.gw.overrides.push((path) => {
      if (path.endsWith("/result") && first) {
        first = false;
        return { status: 413, body: { ok: false, error: { code: "PAYLOAD_TOO_LARGE", message: "too large" } } };
      }
      return undefined;
    });
    await ready(h);
    const { jobId, body } = h.gw.job("echo", {});
    const [rh] = h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.sqs.deleted.includes(rh!), 1000);
    const posts = h.gw.calls(`/v1/jobs/${jobId}/result`);
    expect(posts).toHaveLength(2);
    expect(posts[1]!.body).toMatchObject({ status: "failed", error: { code: "OUTPUT_TOO_LARGE", retryable: false } });
  });

  it("truncates an error over 8 KB", async () => {
    const h = harness();
    h.worker.capability(ECHO_CAP, () => {
      throw new JobError("BIG_FAILURE", "m".repeat(500), { details: { dump: "d".repeat(20_000) } });
    });
    await ready(h);
    const { jobId, body } = h.gw.job("echo", {});
    h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.jobs.get(jobId)!.results.length === 1, 1000);
    const err = h.gw.jobs.get(jobId)!.results[0]!.error!;
    expect(err.code).toBe("BIG_FAILURE");
    expect(err.details).toEqual({ truncated: true });
    expect(Buffer.byteLength(JSON.stringify(err))).toBeLessThanOrEqual(8192);
  });
});

describe("failures", () => {
  it("a retryable JobError is requeued: the message is released, not deleted", async () => {
    const h = harness();
    let attempts = 0;
    h.worker.capability(ECHO_CAP, () => {
      attempts++;
      if (attempts === 1) throw new JobError("UPSTREAM_BUSY", "try later", { retryable: true });
      return { output: { attempts } };
    });
    const failed: any[] = [];
    h.worker.on("job:failed", (e) => failed.push(e));
    await ready(h);
    const { jobId, body } = h.gw.job("echo", {});
    const [rh] = h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.jobs.get(jobId)!.status === "succeeded", 2000, "second attempt");
    expect(h.sqs.releases().map((c) => c.receiptHandle)).toContain(rh);
    expect(h.gw.jobs.get(jobId)!.results[0]!.error).toMatchObject({ code: "UPSTREAM_BUSY", retryable: true });
    expect(failed[0]).toMatchObject({ requeued: true, posted: true });
    expect(attempts).toBe(2);
  });

  it("a non-retryable JobError fails the job and deletes the message", async () => {
    const h = harness();
    h.worker.capability(ECHO_CAP, () => {
      throw new JobError("NOT_FOUND", "nothing there", { retryable: false, details: { q: "x" } });
    });
    await ready(h);
    const { jobId, body } = h.gw.job("echo", {});
    const [rh] = h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.sqs.deleted.includes(rh!), 1000);
    expect(h.gw.jobs.get(jobId)!.status).toBe("failed");
    expect(h.gw.jobs.get(jobId)!.results[0]!.error).toEqual({ code: "NOT_FOUND", message: "nothing there", retryable: false, details: { q: "x" } });
    expect(h.sqs.releases()).toHaveLength(0);
  });

  it("other errors become HANDLER_ERROR, retryable only if the capability is idempotent", async () => {
    const h = harness();
    h.worker.capability({ ...ECHO_CAP, execution: { ...ECHO_CAP.execution, idempotent: true } }, () => {
      throw new Error("kaput");
    });
    h.worker.capability({ ...SLOW_CAP, name: "write_once" }, () => {
      throw new TypeError("nope");
    });
    await ready(h);
    const a = h.gw.job("echo", {}, { maxAttempts: 1 });
    const b = h.gw.job("write_once", {});
    h.sqs.push(HIGH_URL, a.body, b.body);
    await waitFor(() => h.gw.jobs.get(a.jobId)!.results.length === 1 && h.gw.jobs.get(b.jobId)!.results.length === 1, 1000);
    expect(h.gw.jobs.get(a.jobId)!.results[0]!.error).toMatchObject({ code: "HANDLER_ERROR", message: "kaput", retryable: true });
    expect(h.gw.jobs.get(b.jobId)!.results[0]!.error).toMatchObject({ code: "HANDLER_ERROR", message: "nope", retryable: false });
  });

  it("JobError rejects codes that are not UPPER_SNAKE_CASE", () => {
    expect(() => new JobError("not-ok", "x")).toThrow(TypeError);
    expect(new JobError("OK_1", "x").retryable).toBe(false);
  });

  it("a job for an unknown capability fails retryable (another instance may serve it)", async () => {
    const h = harness();
    h.worker.capability(ECHO_CAP, () => ({}));
    await ready(h);
    const { jobId, body } = h.gw.job("missing", {}, { maxAttempts: 1 });
    h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.jobs.get(jobId)!.results.length === 1, 1000);
    expect(h.gw.jobs.get(jobId)!.results[0]!.error).toMatchObject({ code: "UNKNOWN_CAPABILITY", retryable: true });
  });
});

describe("cancellation, deadline, visibility, progress", () => {
  it("aborts ctx.signal on a heartbeat cancel, posts no result and deletes the message", async () => {
    const h = harness({ heartbeatIntervalSeconds: 0.05 });
    let reason: unknown;
    h.worker.capability(SLOW_CAP, (_i, ctx) => {
      return new Promise<never>((_res, rej) => {
        ctx.signal.addEventListener("abort", () => {
          reason = ctx.signal.reason;
          rej(ctx.signal.reason);
        });
      });
    });
    const cancelled: unknown[] = [];
    h.worker.on("job:cancelled", (e) => cancelled.push(e));
    await ready(h);
    const { jobId, body } = h.gw.job("slow", {});
    const [rh] = h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.jobs.get(jobId)!.status === "running", 1000);
    await waitFor(() => h.gw.calls("/heartbeat").some((r) => r.body.activeJobIds.includes(jobId)), 1000, "heartbeat lists the job");
    h.gw.jobs.get(jobId)!.status = "cancelled";
    h.gw.cancelled.add(jobId);
    await waitFor(() => h.sqs.deleted.includes(rh!), 1000, "message deleted");
    expect(reason).toBeInstanceOf(JobAbortedError);
    expect((reason as JobAbortedError).reason).toBe("cancelled");
    expect(h.gw.calls(`/v1/jobs/${jobId}/result`)).toHaveLength(0);
    expect(cancelled).toMatchObject([{ jobId }]);
  });

  it("aborts ctx.signal at the deadline and reports DEADLINE_EXCEEDED", async () => {
    const h = harness();
    h.worker.capability(SLOW_CAP, (_i, ctx) => new Promise<never>((_res, rej) => ctx.signal.addEventListener("abort", () => rej(new Error("stopped")))));
    await ready(h);
    const { jobId, body } = h.gw.job("slow", {}, { timeoutMs: 150 });
    h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.jobs.get(jobId)!.results.length === 1, 2000);
    expect(h.gw.jobs.get(jobId)!.results[0]!.error).toMatchObject({ code: "DEADLINE_EXCEEDED", retryable: false });
  });

  it("extends the message visibility while the handler runs", async () => {
    const h = harness({ visibilityTimeoutSeconds: 0.2 });
    h.worker.capability(SLOW_CAP, async () => {
      await sleep(450);
      return { output: {} };
    });
    await ready(h);
    const { jobId, body } = h.gw.job("slow", {});
    const [rh] = h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.jobs.get(jobId)!.status === "succeeded", 2000);
    const ext = h.sqs.extensions(rh);
    expect(ext.length).toBeGreaterThanOrEqual(3);
    expect(ext.every((c) => c.visibility === 0.2)).toBe(true);
    const n = ext.length;
    await sleep(250);
    expect(h.sqs.extensions(rh)).toHaveLength(n); // stops once the job is done
  });

  it("extends at least every 30 s for the default 60 s visibility", async () => {
    const { VISIBILITY_EXTEND_INTERVAL_MS } = await import("../src/worker");
    expect(VISIBILITY_EXTEND_INTERVAL_MS).toBe(30_000);
  });

  it("ctx.progress posts progress and never throws", async () => {
    const h = harness();
    h.worker.capability(SLOW_CAP, async (_i, ctx) => {
      await ctx.progress(0.5, "halfway");
      await ctx.progress(7);
      return { output: {} };
    });
    await ready(h);
    const { jobId, body } = h.gw.job("slow", {});
    h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.jobs.get(jobId)!.status === "succeeded", 1000);
    expect(h.gw.jobs.get(jobId)!.progress).toEqual([
      { workerId: h.worker.workerId, progress: 0.5, message: "halfway" },
      { workerId: h.worker.workerId, progress: 1 },
    ]);
  });
});

describe("graceful stop", () => {
  it("drains: stops polling, lets in-flight jobs finish, then deregisters", async () => {
    const h = harness();
    const gate = deferred();
    h.worker.capability(SLOW_CAP, () => gate.promise.then(() => ({ output: { done: true } })));
    await ready(h);
    const { jobId, body } = h.gw.job("slow", {});
    h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.jobs.get(jobId)!.status === "running", 1000);
    const stopping = h.worker.stop();
    await sleep(50);
    expect(h.sqs.pendingReceives(HIGH_URL) + h.sqs.pendingReceives(NORMAL_URL)).toBe(0);
    expect(h.gw.calls("/deregister")).toHaveLength(0);
    gate.resolve();
    await stopping;
    expect(h.gw.jobs.get(jobId)!.status).toBe("succeeded");
    const dereg = h.gw.calls("/deregister");
    expect(dereg).toHaveLength(1);
    expect(dereg[0]!.at).toBeGreaterThanOrEqual(h.gw.calls(`/v1/jobs/${jobId}/result`)[0]!.at);
  });

  it("aborts jobs still running after the drain timeout with reason shutdown", async () => {
    const h = harness({}, { drainTimeoutMs: 100 });
    h.worker.capability({ ...SLOW_CAP, execution: { ...SLOW_CAP.execution, idempotent: true } }, (_i, ctx) =>
      new Promise<never>((_res, rej) => ctx.signal.addEventListener("abort", () => rej(ctx.signal.reason))),
    );
    await ready(h);
    const { jobId, body } = h.gw.job("slow", {});
    const [rh] = h.sqs.push(HIGH_URL, body);
    await waitFor(() => h.gw.jobs.get(jobId)!.status === "running", 1000);
    await h.worker.stop();
    expect(h.gw.jobs.get(jobId)!.results[0]!.error).toMatchObject({ code: "WORKER_SHUTDOWN", retryable: true });
    expect(h.sqs.releases().map((c) => c.receiptHandle)).toContain(rh); // requeued → released
  });
});
