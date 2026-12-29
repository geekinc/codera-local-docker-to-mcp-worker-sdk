// Protocol §6 (2026-12-29): two concurrent long-poll loops, normal paused
// while high has work, admission high first, overflow released with
// ChangeMessageVisibility(0), never more messages than free slots.
import { describe, expect, it } from "vitest";
import { Poller, type ReceivedMessage } from "../src/poller";
import { silentLogger } from "../src/logger";
import { Notifier } from "../src/util";
import { deferred, ECHO_CAP, FakeSqs, HIGH_URL, NORMAL_URL, SLOW_CAP, sleep, waitFor } from "./helpers/fakes";
import { harness } from "./helpers/setup";

describe("poll loop (protocol §6)", () => {
  it("runs both long polls at once with WaitTimeSeconds = maxLongPollSeconds", async () => {
    const { sqs, worker } = harness({ maxLongPollSeconds: 20 }, { maxConcurrentJobs: 4 });
    worker.capability(ECHO_CAP, (input) => ({ output: input }));
    await worker.start();
    await waitFor(() => sqs.pendingReceives(HIGH_URL) === 1 && sqs.pendingReceives(NORMAL_URL) === 1, 1000, "both polls");
    const [h] = sqs.receiveCalls(HIGH_URL);
    const [n] = sqs.receiveCalls(NORMAL_URL);
    expect(h).toMatchObject({ wait: 20, max: 4 });
    expect(n).toMatchObject({ wait: 20, max: 4 });
  });

  it("an idle worker admits a high job without waiting on the normal poll", async () => {
    const { gw, sqs, worker } = harness({ maxLongPollSeconds: 20 });
    const startedAt: number[] = [];
    worker.on("job:start", () => startedAt.push(Date.now()));
    worker.capability(ECHO_CAP, (input) => ({ output: input, summary: "ok" }));
    await worker.start();
    await waitFor(() => sqs.pendingReceives(HIGH_URL) === 1 && sqs.pendingReceives(NORMAL_URL) === 1);

    const { jobId, body } = gw.job("echo", { text: "hi" });
    const pushedAt = Date.now();
    sqs.push(HIGH_URL, body);
    await waitFor(() => gw.jobs.get(jobId)!.status === "succeeded", 1000, "high job done");
    expect(startedAt[0]! - pushedAt).toBeLessThan(200);
    // The normal long poll is still the first one and still waiting: nothing waited on it.
    expect(sqs.receiveCalls(NORMAL_URL)).toHaveLength(1);
    expect(sqs.pendingReceives(NORMAL_URL)).toBe(1);
  });

  it("an idle worker admits a normal job at once too", async () => {
    const { gw, sqs, worker } = harness();
    worker.capability(ECHO_CAP, (input) => ({ output: input }));
    await worker.start();
    await waitFor(() => sqs.pendingReceives(NORMAL_URL) === 1);
    const { jobId, body } = gw.job("echo", { text: "n" }, { priority: "normal" });
    sqs.push(NORMAL_URL, body);
    await waitFor(() => gw.jobs.get(jobId)!.status === "succeeded", 500);
  });

  it("pauses the normal loop while high receives keep returning messages", async () => {
    const { gw, sqs, worker } = harness({}, { maxConcurrentJobs: 2 });
    const gates = new Map<string, ReturnType<typeof deferred<void>>>();
    const gateOf = (id: string) => {
      if (!gates.has(id)) gates.set(id, deferred<void>());
      return gates.get(id)!;
    };
    worker.capability(SLOW_CAP, (_i, ctx) => gateOf(ctx.jobId).promise.then(() => ({ output: {} })));
    await worker.start();
    await waitFor(() => sqs.pendingReceives(HIGH_URL) === 1 && sqs.pendingReceives(NORMAL_URL) === 1);

    const [h1, h2, h3] = [gw.job("slow", {}), gw.job("slow", {}), gw.job("slow", {})];
    sqs.push(HIGH_URL, h1!.body, h2!.body, h3!.body); // first receive (max 2) takes h1, h2; h3 stays
    await waitFor(() => gw.jobs.get(h1!.jobId)!.status === "running" && gw.jobs.get(h2!.jobId)!.status === "running", 1000);
    expect((worker as any).poller.highLoopHasWork).toBe(true);

    // The normal long poll that was already waiting ends empty: the loop must not poll again.
    sqs.resolveEmpty(NORMAL_URL);
    const n1 = gw.job("slow", {}, { priority: "normal" });
    sqs.push(NORMAL_URL, n1.body);
    await sleep(50);
    expect(sqs.receiveCalls(NORMAL_URL)).toHaveLength(1);

    // A slot frees: the high loop short-polls (wait 0), gets h3, still has work → normal stays paused.
    gateOf(h1!.jobId).resolve();
    await waitFor(() => gw.jobs.get(h3!.jobId)!.status === "running", 1000, "h3 started");
    await sleep(50);
    expect(gw.jobs.get(n1.jobId)!.status).toBe("queued");
    expect(sqs.receiveCalls(NORMAL_URL)).toHaveLength(1);

    // Next slot: the wait-0 high receive is empty → normal resumes at once.
    gateOf(h2!.jobId).resolve();
    await waitFor(() => gw.jobs.get(n1.jobId)!.status === "running", 1000, "normal job started");
    const waits = sqs.receiveCalls(HIGH_URL).map((c) => c.wait);
    expect(waits.slice(0, 3)).toEqual([20, 0, 0]);
    for (const id of [h3!.jobId, n1.jobId]) gateOf(id).resolve();
  });

  it("after a high burst drains, the next high receive is a short poll and normal resumes without a long poll", async () => {
    const { gw, sqs, worker } = harness({ maxLongPollSeconds: 20 }, { maxConcurrentJobs: 4 });
    const gate = deferred();
    worker.capability(ECHO_CAP, async (input) => {
      await gate.promise;
      return { output: input };
    });
    worker.capability(SLOW_CAP, () => ({ output: {} }));
    await worker.start();
    await waitFor(() => sqs.pendingReceives(HIGH_URL) === 1 && sqs.pendingReceives(NORMAL_URL) === 1);

    const burst = Array.from({ length: 6 }, () => gw.job("echo", {}));
    sqs.push(HIGH_URL, ...burst.map((j) => j.body)); // 4 admitted, 2 left in the queue
    await waitFor(() => burst.filter((j) => gw.jobs.get(j.jobId)!.status === "running").length === 4, 1000, "4 running");
    expect((worker as any).poller.highLoopHasWork).toBe(true);
    // The normal poll that was already waiting ends empty, so the normal loop is now gated on high.
    sqs.resolveEmpty(NORMAL_URL);
    const n1 = gw.job("slow", {}, { priority: "normal" });
    sqs.push(NORMAL_URL, n1.body);
    await sleep(30);
    expect(sqs.receiveCalls(NORMAL_URL)).toHaveLength(1);

    gate.resolve();
    // No resolveEmpty(HIGH_URL): a long poll on the drained high queue never ends in this fake,
    // so the normal job can only run because the drained check was a short poll.
    await waitFor(() => burst.every((j) => gw.jobs.get(j.jobId)!.status === "succeeded"), 2000, "burst done");
    await waitFor(() => gw.jobs.get(n1.jobId)!.status === "succeeded", 1000, "normal job done");

    const high = sqs.receiveCalls(HIGH_URL);
    expect(high[0]!.wait).toBe(20);
    const shorts = high.filter((c) => c.wait === 0);
    expect(shorts.length).toBeGreaterThanOrEqual(2); // one that got the rest of the burst, one that found it empty
    // The normal receive that picked up n1 is the next cycle after the empty short poll.
    const normalResume = sqs.receiveCalls(NORMAL_URL)[1]!;
    expect(normalResume.at).toBeGreaterThanOrEqual(shorts.at(-1)!.at);
    expect(normalResume.at - shorts.at(-1)!.at).toBeLessThan(100);
    // Afterwards the high loop long-polls again.
    await waitFor(() => sqs.pendingReceives(HIGH_URL) === 1, 1000);
    expect(sqs.receiveCalls(HIGH_URL).at(-1)!.wait).toBe(20);
  });

  it("asks for at most min(10, free slots) messages and never holds more than maxConcurrentJobs", async () => {
    const { gw, sqs, worker } = harness({}, { maxConcurrentJobs: 3 });
    const gate = deferred();
    let running = 0;
    let maxRunning = 0;
    worker.capability(SLOW_CAP, async () => {
      running++;
      maxRunning = Math.max(maxRunning, running);
      await gate.promise;
      running--;
      return { output: {} };
    });
    await worker.start();
    await waitFor(() => sqs.pendingReceives(HIGH_URL) === 1 && sqs.pendingReceives(NORMAL_URL) === 1);
    const jobs = Array.from({ length: 7 }, () => gw.job("slow", {}));
    sqs.push(HIGH_URL, jobs[0]!.body);
    await waitFor(() => running === 1);
    sqs.push(HIGH_URL, ...jobs.slice(1).map((j) => j.body));
    await waitFor(() => running === 3, 1000, "3 running");
    await sleep(50);
    expect(running).toBe(3);
    expect(sqs.maxInflightSeen).toBeLessThanOrEqual(3);
    // After the first job took a slot, the next receive asked for 2, then 0 free → no receive.
    const maxes = sqs.receiveCalls(HIGH_URL).map((c) => c.max ?? 0);
    expect(maxes.slice(0, 2)).toEqual([3, 2]);
    expect(Math.max(...maxes)).toBeLessThanOrEqual(3);
    gate.resolve();
    await waitFor(() => [...gw.jobs.values()].every((j) => j.status === "succeeded"), 3000, "all done");
    expect(maxRunning).toBe(3);
    expect(sqs.maxInflightSeen).toBeLessThanOrEqual(3);
  });

  it("admits high first and releases the overflow at once with visibility 0", async () => {
    const { gw, sqs, worker } = harness({}, { maxConcurrentJobs: 1 });
    const gate = deferred();
    worker.capability(SLOW_CAP, () => gate.promise.then(() => ({ output: {} })));
    await worker.start();
    await waitFor(() => sqs.pendingReceives(HIGH_URL) === 1 && sqs.pendingReceives(NORMAL_URL) === 1);
    // Both loops asked for the single free slot; both get a message in the same tick.
    const n = gw.job("slow", {}, { priority: "normal" });
    const h = gw.job("slow", {});
    const [nrh] = sqs.push(NORMAL_URL, n.body);
    sqs.push(HIGH_URL, h.body);
    await waitFor(() => gw.jobs.get(h.jobId)!.status === "running", 1000, "high started");
    await waitFor(() => sqs.releases().length === 1, 1000, "release");
    expect(sqs.releases()[0]).toMatchObject({ queueUrl: NORMAL_URL, receiptHandle: nrh, visibility: 0 });
    expect(gw.jobs.get(n.jobId)!.status).toBe("queued");
    expect(gw.calls(`/v1/jobs/${n.jobId}/start`)).toHaveLength(0);
    gate.resolve();
    // Once the slot frees, the released normal job is received again and runs.
    await waitFor(() => gw.jobs.get(h.jobId)!.status === "succeeded", 1000);
    await waitFor(() => sqs.pendingReceives(HIGH_URL) === 1, 1000, "high polling again");
    sqs.resolveEmpty(HIGH_URL);
    await waitFor(() => gw.jobs.get(n.jobId)!.status === "succeeded", 2000, "normal done");
  });
});

describe("Poller admission", () => {
  it("releases normal messages before high ones when nothing can be admitted", async () => {
    const sqs = new FakeSqs();
    const notifier = new Notifier();
    let admitting = true;
    const admitted: ReceivedMessage[] = [];
    const poller = new Poller({
      maxSlots: 4,
      activeCount: () => admitted.length,
      session: () => ({ transport: sqs, queues: { high: HIGH_URL, normal: NORMAL_URL }, waitTimeSeconds: 20 }),
      canAdmit: () => admitting,
      admit: (r) => admitted.push(r),
      onReceiveError: () => {},
      notifier,
      logger: silentLogger,
    });
    poller.start();
    await waitFor(() => sqs.pendingReceives(HIGH_URL) === 1 && sqs.pendingReceives(NORMAL_URL) === 1);
    admitting = false; // e.g. re-registering: received messages must not be held
    const [h1, h2] = sqs.push(HIGH_URL, "h1", "h2");
    const [n1] = sqs.push(NORMAL_URL, "n1");
    await waitFor(() => sqs.releases().length === 3, 1000, "3 releases");
    expect(sqs.releases().map((c) => c.receiptHandle)).toEqual([n1, h1, h2]);
    expect(admitted).toHaveLength(0);
    admitting = true;
    await poller.stop();
  });

  it("orders a same-tick batch high first", async () => {
    const sqs = new FakeSqs();
    const admitted: string[] = [];
    let active = 0;
    const poller = new Poller({
      maxSlots: 2,
      activeCount: () => active,
      session: () => ({ transport: sqs, queues: { high: HIGH_URL, normal: NORMAL_URL }, waitTimeSeconds: 20 }),
      canAdmit: () => true,
      admit: (r) => {
        active++;
        admitted.push(r.message.body);
      },
      onReceiveError: () => {},
      notifier: new Notifier(),
      logger: silentLogger,
    });
    poller.start();
    await waitFor(() => sqs.pendingReceives(HIGH_URL) === 1 && sqs.pendingReceives(NORMAL_URL) === 1);
    sqs.push(NORMAL_URL, "n1", "n2");
    sqs.push(HIGH_URL, "h1");
    await waitFor(() => admitted.length === 2);
    await waitFor(() => sqs.releases().length === 1);
    expect(admitted).toEqual(["h1", "n1"]);
    expect(sqs.releases()[0]!.queueUrl).toBe(NORMAL_URL);
    await poller.stop();
  });

  it("backs off and keeps polling after a receive error", async () => {
    const sqs = new FakeSqs();
    let fail = 2;
    const errors: unknown[] = [];
    const orig = sqs.receive.bind(sqs);
    sqs.receive = (url, max, wait, signal) => {
      if (url === HIGH_URL && fail-- > 0) return Promise.reject(Object.assign(new Error("boom"), { name: "ServiceUnavailable" }));
      return orig(url, max, wait, signal);
    };
    const poller = new Poller({
      maxSlots: 1,
      activeCount: () => 0,
      session: () => ({ transport: sqs, queues: { high: HIGH_URL, normal: NORMAL_URL }, waitTimeSeconds: 20 }),
      canAdmit: () => true,
      admit: () => {},
      onReceiveError: (_p, e) => errors.push(e),
      notifier: new Notifier(),
      logger: silentLogger,
      random: () => 0,
    });
    poller.start();
    await waitFor(() => sqs.pendingReceives(HIGH_URL) === 1, 1000);
    expect(errors).toHaveLength(2);
    await poller.stop();
    expect(sqs.pendingReceives(HIGH_URL)).toBe(0);
  });
});
