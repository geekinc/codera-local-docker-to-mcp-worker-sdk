import { afterEach } from "vitest";
import { createWorker, silentLogger, type Worker, type WorkerOptions } from "../../src/index";
import { FakeGateway, FakeSqs, type GatewayOptions } from "./fakes";

const started: Worker[] = [];

afterEach(async () => {
  await Promise.all(started.splice(0).map((w) => w.stop()));
});

export interface Harness {
  gw: FakeGateway;
  sqs: FakeSqs;
  worker: Worker;
}

export function harness(gwOpts: GatewayOptions = {}, workerOpts: Partial<WorkerOptions> = {}, sqsMode: "manual" | "timed" = "manual"): Harness {
  const gw = new FakeGateway(gwOpts);
  const sqs = new FakeSqs(sqsMode);
  const worker = createWorker({
    apiUrl: "https://api.test.local/prod",
    token: "ldm_wkr_test",
    type: "echo",
    instanceId: "test-1",
    version: "1.0.0",
    maxConcurrentJobs: 2,
    logger: silentLogger,
    handleSignals: false,
    drainTimeoutMs: 2000,
    fetch: gw.fetch,
    sqsTransport: sqs.factory,
    ...workerOpts,
  });
  started.push(worker);
  return { gw, sqs, worker };
}
