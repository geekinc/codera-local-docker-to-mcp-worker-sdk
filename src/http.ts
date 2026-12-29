// Worker API client: JSON over HTTPS with the `{ ok, data }` envelope
// (protocol §8) and full-jitter backoff on 5xx, 429 and network errors.
import { ApiError } from "./errors";
import type { Logger } from "./logger";
import { anySignal, backoffDelay, MAX_BACKOFF_MS, sleep } from "./util";
import { SDK_NAME, SDK_VERSION } from "./version";

export type FetchLike = (input: string, init: RequestInit) => Promise<Response>;

export interface CallOptions {
  /** Retries after the first attempt for transient errors. `Infinity` = until `signal` aborts. */
  retries?: number;
  /** Aborts the request and any backoff wait. */
  signal?: AbortSignal;
}

export interface ApiClientOptions {
  apiUrl: string;
  token: string;
  fetch?: FetchLike;
  logger: Logger;
  /** Per-request timeout (default 30 s). */
  requestTimeoutMs?: number;
  random?: () => number;
}

export class ApiClient {
  private readonly base: string;
  private readonly token: string;
  private readonly fetchImpl: FetchLike;
  private readonly logger: Logger;
  private readonly timeoutMs: number;
  private readonly random: () => number;

  constructor(opts: ApiClientOptions) {
    this.base = opts.apiUrl.replace(/\/+$/, "");
    this.token = opts.token;
    this.fetchImpl = opts.fetch ?? ((input, init) => fetch(input, init));
    this.logger = opts.logger;
    this.timeoutMs = opts.requestTimeoutMs ?? 30_000;
    this.random = opts.random ?? Math.random;
  }

  /** POST `body` (JSON) to `path`; returns the envelope's `data` (undefined for 204). */
  async post<T>(path: string, body: unknown, opts: CallOptions = {}): Promise<T> {
    const retries = opts.retries ?? 4;
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.once<T>(path, body, opts.signal);
      } catch (err) {
        const e = err instanceof ApiError ? err : new ApiError(0, "NETWORK_ERROR", String(err), path, undefined, err);
        if (!e.transient || attempt >= retries || opts.signal?.aborted) throw e;
        let delay = backoffDelay(attempt, this.random);
        if (e.retryAfterSeconds !== undefined) delay = Math.min(MAX_BACKOFF_MS, Math.max(delay, e.retryAfterSeconds * 1000));
        this.logger.debug("worker api retry", { path, status: e.status, code: e.code, attempt: attempt + 1, delayMs: delay });
        await sleep(delay, opts.signal);
        if (opts.signal?.aborted) throw e;
      }
    }
  }

  private async once<T>(path: string, body: unknown, signal?: AbortSignal): Promise<T> {
    const timeout = new AbortController();
    const timer = setTimeout(() => timeout.abort(new Error("request timed out")), this.timeoutMs);
    const combined = anySignal([signal, timeout.signal]);
    let res: Response;
    try {
      res = await this.fetchImpl(`${this.base}${path}`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          accept: "application/json",
          authorization: `Bearer ${this.token}`,
          "user-agent": `${SDK_NAME}/${SDK_VERSION}`,
        },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: combined.signal,
      });
    } catch (err) {
      const msg = timeout.signal.aborted ? "request timed out" : err instanceof Error ? err.message : "fetch failed";
      throw new ApiError(0, "NETWORK_ERROR", msg, path, undefined, err);
    } finally {
      clearTimeout(timer);
      combined.dispose();
    }
    if (res.status === 204) return undefined as T;
    let json: unknown;
    try {
      const text = await res.text();
      json = text ? JSON.parse(text) : undefined;
    } catch {
      json = undefined;
    }
    const env = (json && typeof json === "object" ? json : {}) as { ok?: unknown; data?: unknown; error?: { code?: unknown; message?: unknown } };
    if (res.ok && env.ok === true) return env.data as T;
    const code = typeof env.error?.code === "string" ? env.error.code : "HTTP_ERROR";
    const message = typeof env.error?.message === "string" ? env.error.message : res.statusText || "request failed";
    const ra = Number(res.headers.get("retry-after"));
    throw new ApiError(res.ok ? 502 : res.status, code, message, path, Number.isFinite(ra) && ra > 0 ? ra : undefined);
  }
}
