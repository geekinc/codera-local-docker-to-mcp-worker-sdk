// The copied contracts stay verbatim: schemas/v1/ and src/shared-types/index.ts
// must equal the orchestrator's canonical files when the orchestrator repo is
// checked out next to this one (it is not in CI, so the test skips there).
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { SDK_NAME, SDK_VERSION } from "../src/version";
import { PROTOCOL_MAJOR } from "../src/shared-types/index";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const orchestrator = [
  process.env.LDM_ORCHESTRATOR_DIR,
  join(root, "..", "codera-local-docker-to-mcp-orchestrator"),
  join(root, "..", "local-docker-to-mcp-orchestrator"),
].find((d): d is string => !!d && existsSync(join(d, "types", "index.ts")));

describe.skipIf(!orchestrator)("contracts match the orchestrator", () => {
  it("schemas/v1/ are verbatim copies", () => {
    const canonical = readdirSync(join(orchestrator!, "schemas", "v1")).filter((f) => f.endsWith(".json")).sort();
    const local = readdirSync(join(root, "schemas", "v1")).filter((f) => f.endsWith(".json")).sort();
    expect(local).toEqual(canonical);
    for (const f of canonical) {
      expect(readFileSync(join(root, "schemas", "v1", f), "utf8"), f).toBe(readFileSync(join(orchestrator!, "schemas", "v1", f), "utf8"));
    }
  });

  it("src/shared-types/index.ts is the synced copy", () => {
    expect(readFileSync(join(root, "src", "shared-types", "index.ts"), "utf8")).toBe(readFileSync(join(orchestrator!, "types", "index.ts"), "utf8"));
  });
});

describe("package metadata", () => {
  const pkg = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
  it("SDK_NAME / SDK_VERSION match package.json", () => {
    expect(SDK_NAME).toBe(pkg.name);
    expect(SDK_VERSION).toBe(pkg.version);
  });
  it("SDK major equals protocol major", () => {
    expect(Number(String(pkg.version).split(".")[0])).toBe(PROTOCOL_MAJOR);
  });
});
