// Error classes of the SDK.
import type { JobError as WireJobError } from "./shared-types/index";

const CODE_RE = /^[A-Z][A-Z0-9_]*$/;

export interface JobErrorOptions {
  /** Whether the gateway may retry the job (default false). */
  retryable?: boolean;
  /** Extra structured information. Truncated if the error would exceed 8 KB. */
  details?: Record<string, unknown>;
  cause?: unknown;
}

/**
 * Throw from a capability handler to fail the job with a specific error code.
 *
 * ```ts
 * throw new JobError("NOT_FOUND", "No memory matches that question", { retryable: false });
 * ```
 */
export class JobError extends Error {
  override readonly name = "JobError";
  readonly code: string;
  readonly retryable: boolean;
  readonly details: Record<string, unknown> | undefined;

  constructor(code: string, message: string, options: JobErrorOptions = {}) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    if (!CODE_RE.test(code)) throw new TypeError(`JobError code must be UPPER_SNAKE_CASE, got "${code}"`);
    this.code = code;
    this.retryable = options.retryable === true;
    this.details = options.details;
  }

  /** The wire form posted in a failed result. */
  toWire(): WireJobError {
    const e: WireJobError = { code: this.code, message: this.message, retryable: this.retryable };
    if (this.details !== undefined) e.details = this.details;
    return e;
  }
}

/** A non-2xx answer (or a network failure) from the Worker API. */
export class ApiError extends Error {
  override readonly name = "ApiError";
  /** HTTP status, or 0 for a network error / timeout. */
  readonly status: number;
  /** Gateway error code (`WORKER_NOT_FOUND`, `JOB_NOT_STARTABLE`, …), `NETWORK_ERROR` or `HTTP_ERROR`. */
  readonly code: string;
  /** The request path (never includes the token). */
  readonly path: string;
  /** Seconds from a `Retry-After` header, when present. */
  readonly retryAfterSeconds: number | undefined;

  constructor(status: number, code: string, message: string, path: string, retryAfterSeconds?: number, cause?: unknown) {
    super(`${path}: ${status || "network"} ${code}: ${message}`, cause === undefined ? undefined : { cause });
    this.status = status;
    this.code = code;
    this.path = path;
    this.retryAfterSeconds = retryAfterSeconds;
  }

  /** Protocol §8: retry 5xx, 429 and network errors; never other 4xx. */
  get transient(): boolean {
    return this.status === 0 || this.status === 429 || this.status >= 500;
  }
}

/** A problem with the worker's own configuration (bad option, invalid capability or manifest). */
export class WorkerConfigError extends Error {
  override readonly name = "WorkerConfigError";
}

/** Emitted on the worker's `error` event for runtime problems the SDK handled. */
export class WorkerError extends Error {
  override readonly name = "WorkerError";
  readonly code: string;
  readonly fatal: boolean;
  readonly data: Record<string, unknown> | undefined;

  constructor(code: string, message: string, opts: { fatal?: boolean; cause?: unknown; data?: Record<string, unknown> } = {}) {
    super(message, opts.cause === undefined ? undefined : { cause: opts.cause });
    this.code = code;
    this.fatal = opts.fatal === true;
    this.data = opts.data;
  }
}
