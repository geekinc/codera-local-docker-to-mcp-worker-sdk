#!/usr/bin/env bash
# Install the SDK from a spec into a clean temp directory and import it with
# both ESM and CommonJS. Used by CI (packed tarball) and after a release
# (git tag).
#
#   bash scripts/smoke-install.sh ./local-docker-to-mcp-worker-sdk-1.0.0.tgz
#   bash scripts/smoke-install.sh github:geekinc/codera-local-docker-to-mcp-worker-sdk#v1.0.0
set -euo pipefail
SPEC="${1:?usage: smoke-install.sh <npm install spec>}"
case "$SPEC" in
  ./*|../*|/*) SPEC="$(cd "$(dirname "$SPEC")" && pwd)/$(basename "$SPEC")" ;;
esac
DIR="$(mktemp -d "${TMPDIR:-/tmp}/ldm-sdk-smoke.XXXXXX")"
trap 'rm -rf "$DIR"' EXIT
cd "$DIR"
npm init -y >/dev/null
npm install --no-audit --no-fund "$SPEC" >/dev/null
cat > esm.mjs <<'JS'
import { createWorker, JobError, SDK_VERSION, PROTOCOL_VERSION } from "@local-docker-to-mcp/worker-sdk";
const w = createWorker({ apiUrl: "https://example.invalid/prod", token: "x", type: "echo", version: "1.0.0", handleSignals: false, logLevel: "silent" });
w.capability({ name: "echo", version: "1.0.0", description: "d", inputSchema: { type: "object" }, execution: { mode: "sync", expectedDurationMs: 1, timeoutMs: 1000, priority: "high" }, effects: "none" }, () => ({}));
const m = w.buildManifest();
if (m.sdk.version !== SDK_VERSION || m.protocolVersion !== PROTOCOL_VERSION || typeof JobError !== "function") throw new Error("bad ESM import");
console.log(`esm ok: sdk ${SDK_VERSION}, protocol ${PROTOCOL_VERSION}`);
JS
cat > cjs.cjs <<'JS'
const { createWorker, SDK_VERSION } = require("@local-docker-to-mcp/worker-sdk");
if (typeof createWorker !== "function") throw new Error("bad CJS import");
console.log(`cjs ok: sdk ${SDK_VERSION}`);
JS
node esm.mjs
node cjs.cjs
echo "installed from: $SPEC"
