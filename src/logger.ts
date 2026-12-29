// Logger interface and the default JSON-lines logger (stderr).
// The SDK never logs tokens, AWS credentials, job inputs or job outputs.

export type LogFields = Record<string, unknown>;

export interface Logger {
  debug(msg: string, fields?: LogFields): void;
  info(msg: string, fields?: LogFields): void;
  warn(msg: string, fields?: LogFields): void;
  error(msg: string, fields?: LogFields): void;
}

export type LogLevel = "debug" | "info" | "warn" | "error" | "silent";

const ORDER: Record<LogLevel, number> = { debug: 10, info: 20, warn: 30, error: 40, silent: 100 };

/** One JSON object per line on stderr: `{"t":…,"level":…,"msg":…,…fields}`. */
export function createJsonLogger(level: LogLevel = "info", write: (line: string) => void = (l) => process.stderr.write(l)): Logger {
  const min = ORDER[level] ?? ORDER.info;
  const log = (lvl: Exclude<LogLevel, "silent">) => (msg: string, fields?: LogFields) => {
    if (ORDER[lvl] < min) return;
    let line: string;
    try {
      line = JSON.stringify({ t: new Date().toISOString(), level: lvl, sdk: "worker-sdk", msg, ...fields });
    } catch {
      line = JSON.stringify({ t: new Date().toISOString(), level: lvl, sdk: "worker-sdk", msg });
    }
    write(`${line}\n`);
  };
  return { debug: log("debug"), info: log("info"), warn: log("warn"), error: log("error") };
}

export const silentLogger: Logger = { debug() {}, info() {}, warn() {}, error() {} };

/** Wrap a user logger so a throwing logger can never break the SDK. */
export function safeLogger(l: Logger): Logger {
  const wrap = (fn: Logger[keyof Logger]) => (msg: string, fields?: LogFields) => {
    try {
      fn.call(l, msg, fields);
    } catch {
      /* a broken logger must not break the worker */
    }
  };
  return { debug: wrap(l.debug), info: wrap(l.info), warn: wrap(l.warn), error: wrap(l.error) };
}
