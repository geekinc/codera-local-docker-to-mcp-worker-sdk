// Local JSON Schema validation (draft 2020-12, Ajv + ajv-formats), using the
// verbatim protocol schemas in schemas/v1/ — the same ones the gateway uses.
import Ajv2020Import from "ajv/dist/2020.js";
import type { ErrorObject, ValidateFunction } from "ajv";
import addFormatsImport from "ajv-formats";
import jobMessageSchema from "../schemas/v1/job-message.schema.json";
import jobResultSchema from "../schemas/v1/job-result.schema.json";
import workerManifestSchema from "../schemas/v1/worker-manifest.schema.json";

// CJS/ESM interop: both packages export the function as module.exports and as `.default`.
type AjvCtor = typeof Ajv2020Import;
const Ajv2020 = ((Ajv2020Import as unknown as { default?: AjvCtor }).default ?? Ajv2020Import) as AjvCtor;
type AddFormats = typeof addFormatsImport;
const addFormats = ((addFormatsImport as unknown as { default?: AddFormats }).default ?? addFormatsImport) as AddFormats;

export type ValidationResult = { valid: true } | { valid: false; reason: string };

function newAjv(): InstanceType<AjvCtor> {
  // strict: false, like the gateway: worker schemas may carry annotations Ajv does not know.
  const ajv = new Ajv2020({ strict: false, allErrors: false, validateFormats: true });
  addFormats(ajv);
  return ajv;
}

const REASON_MAX = 300;

/** A short reason from Ajv errors (never includes the data itself). */
export function describeErrors(errors: ErrorObject[] | null | undefined): string {
  const e = errors?.[0];
  if (!e) return "invalid";
  let text = `${e.instancePath || "(root)"} ${e.message ?? "is invalid"}`;
  if (e.keyword === "additionalProperties" && e.params && "additionalProperty" in e.params) {
    text += `: ${String((e.params as { additionalProperty: unknown }).additionalProperty)}`;
  }
  return text.length > REASON_MAX ? `${text.slice(0, REASON_MAX - 1)}…` : text;
}

function run(fn: ValidateFunction, data: unknown): ValidationResult {
  return fn(data) ? { valid: true } : { valid: false, reason: describeErrors(fn.errors) };
}

const protocolAjv = newAjv();
const manifestFn = protocolAjv.compile(workerManifestSchema);
const capabilityFn = protocolAjv.getSchema(`${workerManifestSchema.$id}#/$defs/capability`) as ValidateFunction;
const jobMessageFn = protocolAjv.compile(jobMessageSchema);
const jobResultFn = protocolAjv.compile(jobResultSchema);

export const validateManifest = (m: unknown) => run(manifestFn, m);
export const validateCapabilityShape = (c: unknown) => run(capabilityFn, c);
export const validateJobMessage = (m: unknown) => run(jobMessageFn, m);
export const validateJobResult = (r: unknown) => run(jobResultFn, r);

/**
 * Compile a capability's own schema. Each schema gets its own Ajv instance so
 * one capability's `$id` cannot collide with another's. Throws when the schema
 * does not compile.
 */
export function compileSchema(schema: Record<string, unknown>): (data: unknown) => ValidationResult {
  const fn = newAjv().compile(schema);
  return (data) => run(fn, data);
}
