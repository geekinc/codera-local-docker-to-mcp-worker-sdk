// The SQS poll algorithm of Worker Protocol v1 §6 (2026-12-29 version).
//
// Two receive loops run at the same time, one per queue. Each long-polls with
// WaitTimeSeconds = maxLongPollSeconds and MaxNumberOfMessages =
// min(10, free slots).
//   - High loop:   receives whenever there is at least one free slot.
//                  Straight after a receive that returned messages, the next
//                  high receive uses WaitTimeSeconds=0, so an empty high queue
//                  is noticed at once and the normal loop resumes.
//   - Normal loop: receives only when there is a free slot AND the high
//                  loop's last receive returned no messages.
//   - Admission:   received messages are admitted into free slots high first.
//                  A message that finds no free slot is released at once with
//                  ChangeMessageVisibility(0), normal ones before high ones.
// Messages received but not yet admitted count against the free slots, so
// one loop never asks for slots the other has just filled.
import type { JobPriority, WorkerQueues } from "./shared-types/index";
import type { Logger } from "./logger";
import { isAbortError, type SqsMessage, type SqsTransport } from "./sqs";
import { backoffDelay, errorMessage, Notifier, sleep } from "./util";

export interface ReceivedMessage {
  priority: JobPriority;
  queueUrl: string;
  message: SqsMessage;
  transport: SqsTransport;
}

export interface PollSession {
  transport: SqsTransport;
  queues: WorkerQueues;
  waitTimeSeconds: number;
}

export interface PollerDeps {
  maxSlots: number;
  /** Jobs currently holding a slot. */
  activeCount(): number;
  /** The current queues and transport, or undefined while (re)registering. */
  session(): PollSession | undefined;
  /** False while the worker is (re)registering or stopping: messages are released, not admitted. */
  canAdmit(): boolean;
  /** Take a slot for `msg`. Must increase activeCount() synchronously. */
  admit(msg: ReceivedMessage): void;
  /** Called on a receive failure (before the backoff wait). */
  onReceiveError(priority: JobPriority, err: unknown): void;
  /** Woken when a slot frees or the session changes. Shared with the worker. */
  notifier: Notifier;
  logger: Logger;
  random?: () => number;
}

const PRIORITY_ORDER: Record<JobPriority, number> = { high: 0, normal: 1 };

export class Poller {
  private stopped = false;
  private readonly abort = new AbortController();
  /** Whether the high loop's last receive returned messages (§6: normal pauses meanwhile). */
  private highHasWork = false;
  private pending: ReceivedMessage[] = [];
  private admitScheduled = false;
  private loops: Promise<void>[] = [];
  private releases: Promise<void> = Promise.resolve();

  constructor(private readonly deps: PollerDeps) {}

  /** Free slots for a new receive: slots minus running jobs minus messages awaiting admission. */
  freeSlots(): number {
    return this.deps.maxSlots - this.deps.activeCount() - this.pending.length;
  }

  /** For tests and diagnostics. */
  get highLoopHasWork(): boolean {
    return this.highHasWork;
  }

  start(): void {
    if (this.loops.length) return;
    this.loops = [this.loop("high"), this.loop("normal")];
  }

  /** Stop both loops (aborting their long polls) and release anything not yet admitted. */
  async stop(): Promise<void> {
    if (!this.stopped) {
      this.stopped = true;
      this.abort.abort();
      this.deps.notifier.notify();
    }
    await Promise.allSettled(this.loops);
    if (this.pending.length) this.admitPending();
    await this.releases;
  }

  private ready(priority: JobPriority): boolean {
    if (!this.deps.canAdmit() || !this.deps.session()) return false;
    if (this.freeSlots() <= 0) return false;
    return priority === "high" || !this.highHasWork;
  }

  private async loop(priority: JobPriority): Promise<void> {
    let failures = 0;
    while (!this.stopped) {
      await this.deps.notifier.until(() => this.stopped || this.ready(priority), this.abort.signal);
      if (this.stopped) break;
      const session = this.deps.session();
      if (!session) continue;
      const max = Math.min(10, this.freeSlots());
      if (max <= 0) continue;
      let messages: SqsMessage[];
      try {
        // §6: after a non-empty high receive, do not long-poll: check the high queue once more at once.
        const wait = priority === "high" && this.highHasWork ? 0 : session.waitTimeSeconds;
        messages = await session.transport.receive(session.queues[priority], max, wait, this.abort.signal);
      } catch (err) {
        if (this.stopped) break;
        if (isAbortError(err)) continue;
        failures++;
        this.deps.logger.warn("sqs receive failed", { queue: priority, error: (err as { name?: string })?.name ?? errorMessage(err), failures });
        try {
          this.deps.onReceiveError(priority, err);
        } catch {
          /* never let a callback kill the loop */
        }
        await sleep(backoffDelay(failures, this.deps.random), this.abort.signal);
        continue;
      }
      failures = 0;
      if (priority === "high") this.highHasWork = messages.length > 0;
      if (messages.length) this.enqueue(priority, session, messages);
      // A high receive that came back empty un-pauses the normal loop.
      this.deps.notifier.notify();
    }
  }

  private enqueue(priority: JobPriority, session: PollSession, messages: SqsMessage[]): void {
    for (const message of messages) {
      this.pending.push({ priority, queueUrl: session.queues[priority], message, transport: session.transport });
    }
    if (!this.admitScheduled) {
      this.admitScheduled = true;
      // Admit on the next turn of the event loop, so messages that both loops
      // received at the same moment are ordered high first.
      setImmediate(() => this.admitPending());
    }
  }

  private admitPending(): void {
    this.admitScheduled = false;
    const batch = this.pending.splice(0);
    if (!batch.length) return;
    batch.sort((a, b) => PRIORITY_ORDER[a.priority] - PRIORITY_ORDER[b.priority]);
    const overflow: ReceivedMessage[] = [];
    for (const r of batch) {
      if (!this.stopped && this.deps.canAdmit() && this.deps.activeCount() < this.deps.maxSlots) {
        try {
          this.deps.admit(r);
        } catch (err) {
          this.deps.logger.error("admit failed", { error: errorMessage(err) });
          overflow.push(r);
        }
      } else {
        overflow.push(r);
      }
    }
    if (overflow.length) {
      // Release normal ones before high ones (§6).
      overflow.sort((a, b) => PRIORITY_ORDER[b.priority] - PRIORITY_ORDER[a.priority]);
      this.deps.logger.debug("releasing messages without a free slot", { count: overflow.length });
      this.releases = this.releases.then(async () => {
        for (const r of overflow) {
          try {
            await r.transport.changeVisibility(r.queueUrl, r.message.receiptHandle, 0);
          } catch (err) {
            this.deps.logger.warn("release of a message failed", { queue: r.priority, error: (err as { name?: string })?.name ?? errorMessage(err) });
          }
        }
      });
    }
    this.deps.notifier.notify();
  }
}
