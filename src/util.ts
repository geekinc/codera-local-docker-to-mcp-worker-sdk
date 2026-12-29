// Small timing helpers.

/** Maximum delay of the exponential backoff (protocol §8, TASK-006 AC6). */
export const MAX_BACKOFF_MS = 30_000;
const BASE_BACKOFF_MS = 250;

/** Full-jitter exponential backoff: uniform in [0, min(cap, base · 2^attempt)). */
export function backoffDelay(attempt: number, random: () => number = Math.random): number {
  const ceiling = Math.min(MAX_BACKOFF_MS, BASE_BACKOFF_MS * 2 ** Math.max(0, attempt));
  return Math.floor(random() * ceiling);
}

/** Sleep `ms`; resolves early (never rejects) when `signal` aborts. */
export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve();
    const done = () => {
      clearTimeout(t);
      signal?.removeEventListener("abort", done);
      resolve();
    };
    const t = setTimeout(done, Math.max(0, ms));
    signal?.addEventListener("abort", done, { once: true });
  });
}

/** An AbortSignal that aborts when any input aborts (AbortSignal.any needs Node ≥ 20.3). */
export function anySignal(signals: (AbortSignal | undefined)[]): { signal: AbortSignal; dispose: () => void } {
  const ctl = new AbortController();
  const list = signals.filter((s): s is AbortSignal => s !== undefined);
  const cleanups: (() => void)[] = [];
  for (const s of list) {
    if (s.aborted) {
      ctl.abort(s.reason);
      break;
    }
    const on = () => ctl.abort(s.reason);
    s.addEventListener("abort", on, { once: true });
    cleanups.push(() => s.removeEventListener("abort", on));
  }
  return { signal: ctl.signal, dispose: () => cleanups.forEach((c) => c()) };
}

/**
 * A level-triggered wake-up: `wait()` resolves on the next `notify()`.
 * Loops re-check their condition after every wake-up.
 */
export class Notifier {
  private waiters: (() => void)[] = [];

  notify(): void {
    const w = this.waiters;
    this.waiters = [];
    for (const fn of w) fn();
  }

  wait(signal?: AbortSignal): Promise<void> {
    return new Promise((resolve) => {
      if (signal?.aborted) return resolve();
      const done = () => {
        signal?.removeEventListener("abort", done);
        resolve();
      };
      this.waiters.push(done);
      signal?.addEventListener("abort", done, { once: true });
    });
  }

  /** Wait until `cond()` is true or `signal` aborts. */
  async until(cond: () => boolean, signal?: AbortSignal): Promise<void> {
    while (!cond() && !signal?.aborted) await this.wait(signal);
  }
}

/** UTF-8 byte length of the JSON serialization of `v` (as the gateway measures it). */
export function jsonBytes(v: unknown): number {
  return Buffer.byteLength(JSON.stringify(v ?? null), "utf8");
}

export function errorMessage(err: unknown): string {
  if (err instanceof Error) return err.message;
  return typeof err === "string" ? err : "unknown error";
}
