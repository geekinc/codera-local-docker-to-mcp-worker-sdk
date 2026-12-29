// Example worker: type `echo` with two capabilities.
//   echo  (sync, high):   returns its input and a speakable summary
//   sleep (async, normal): waits `seconds`, honouring cancellation
//
//   LDM_API_URL=https://<api-id>.execute-api.<region>.amazonaws.com/prod \
//   LDM_WORKER_TOKEN=ldm_wkr_… node dist/index.js
import { pathToFileURL } from "node:url";
import { createWorker, JobError, type Worker, type WorkerOptions } from "@local-docker-to-mcp/worker-sdk";

export type EchoWorkerOptions = Pick<WorkerOptions, "apiUrl" | "token"> & Partial<WorkerOptions>;

export function createEchoWorker(options: EchoWorkerOptions): Worker {
  const worker = createWorker({
    type: "echo",
    version: "1.0.0",
    displayName: "Echo",
    description: "Example worker for testing the gateway.",
    maxConcurrentJobs: 2,
    ...options,
  });

  worker.capability<{ text?: string }, { text?: string }>(
    {
      name: "echo",
      version: "1.0.0",
      title: "Echo",
      description: "Returns its input unchanged. Use it to test that the gateway and a worker are connected.",
      inputSchema: { type: "object", properties: { text: { type: "string", description: "Text to echo" } } },
      outputSchema: { type: "object" },
      execution: { mode: "sync", expectedDurationMs: 50, timeoutMs: 15000, priority: "high", idempotent: true, maxAttempts: 3 },
      effects: "none",
    },
    (input) => ({
      output: input,
      summary: input.text ? `Echo: ${input.text.slice(0, 200)}` : "Echo with no text.",
    }),
  );

  worker.capability<{ seconds?: number }, { sleptSeconds: number }>(
    {
      name: "sleep",
      version: "1.0.0",
      title: "Sleep",
      description: "Waits the given number of seconds, then answers. Use it to test long-running (async) jobs.",
      inputSchema: { type: "object", properties: { seconds: { type: "integer", minimum: 0, maximum: 600, default: 5 } } },
      execution: { mode: "async", expectedDurationMs: 5000, timeoutMs: 900000, priority: "normal", idempotent: true, maxAttempts: 3 },
      effects: "none",
    },
    async (input, ctx) => {
      const seconds = input.seconds ?? 5;
      for (let i = 0; i < seconds; i++) {
        await new Promise((resolve) => setTimeout(resolve, 1000));
        if (ctx.signal.aborted) throw new JobError("INTERRUPTED", "Sleep was interrupted", { retryable: true });
        await ctx.progress((i + 1) / seconds, `Slept ${i + 1} of ${seconds} seconds`);
      }
      return { output: { sleptSeconds: seconds }, summary: `Slept for ${seconds} seconds.` };
    },
  );

  return worker;
}

async function main(): Promise<void> {
  const apiUrl = process.env.LDM_API_URL;
  const token = process.env.LDM_WORKER_TOKEN;
  if (!apiUrl || !token) {
    process.stderr.write("usage: LDM_API_URL=<api url> LDM_WORKER_TOKEN=ldm_wkr_… node dist/index.js\n");
    process.exit(2);
  }
  const worker = createEchoWorker({ apiUrl, token, instanceId: process.env.LDM_INSTANCE_ID || undefined });
  let fatal = false;
  worker.on("error", (err) => {
    // Already logged by the SDK. A fatal error (e.g. the token was revoked) stops the worker.
    if ((err as { fatal?: boolean }).fatal) fatal = true;
  });
  worker.on("stopped", () => process.exit(fatal ? 1 : 0));
  await worker.start(); // SIGTERM / SIGINT drain and exit (handleSignals default)
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((err: unknown) => {
    process.stderr.write(`echo worker failed to start: ${err instanceof Error ? err.message : String(err)}\n`);
    process.exit(1);
  });
}
