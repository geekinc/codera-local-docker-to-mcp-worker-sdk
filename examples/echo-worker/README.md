# Echo worker (example)

A worker of type `echo` built with the SDK. It has two capabilities:

| Capability | Mode | Priority | What it does |
|---|---|---|---|
| `echo` | sync | high | Returns its input and the summary `Echo: <text>` |
| `sleep` | async | normal | Waits `seconds` (default 5), reporting progress each second, and stops early when cancelled |

## Run with Docker

Build from the repository root:

```bash
docker build -f examples/echo-worker/Dockerfile -t ldm-echo-worker .
```

Run it with the Worker API URL and a worker token (create one in the admin
console or with `POST /v1/admin/tokens {"kind":"worker","label":"echo"}`):

```bash
docker run --rm --stop-timeout 30 \
  -e LDM_API_URL=https://<api-id>.execute-api.<region>.amazonaws.com/prod \
  -e LDM_WORKER_TOKEN=ldm_wkr_… \
  -e LDM_INSTANCE_ID=echo-01 \
  ldm-echo-worker
```

- The container makes outbound HTTPS calls only (Worker API and SQS). It needs no inbound ports.
- It runs as the non-root `node` user.
- On `docker stop` (SIGTERM) the SDK stops polling, lets running jobs finish for up to 25 s, and
  deregisters. `--stop-timeout 30` gives it that time (Docker's default is 10 s).
- `LDM_INSTANCE_ID` is optional. It defaults to the container hostname. Set it so that the worker
  keeps the same identity across restarts.

## Run without Docker

```bash
npm ci && npm run build
npx tsc -p examples/echo-worker/tsconfig.json
LDM_API_URL=… LDM_WORKER_TOKEN=… node examples/echo-worker/dist/index.js
```
